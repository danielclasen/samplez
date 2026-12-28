//! The engine bridge against a real replicated engine on an MXL domain:
//! what reports carry of it, and what contact hands it.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use samplez::blocks::{HEALTHY, PAGE, Standing};
use samplez::{Config, DuckTargets, Engine, Entry, InputState, Replication, Targets};
use samplez_dsp::{GateParams, StripParam};
use samplez_mxl::output::{self, Creation, OutputConfig};
use samplez_mxl::{Instance, time};
use samplez_replica::bootstrap::random_id;
use samplez_replica::bridge::{EngineAudio, PAGES_REPORTED};
use samplez_replica::contact::{Audio, Timing};
use samplez_replica::dedup::Limits;
use samplez_replica::entry::{Body, Command, Origin, Request, SessionKey};
use samplez_replica::report::{Page, page_digest, status_of};
use samplez_replica::resync::{CoreReply, Failed, Missed, Source};
use samplez_replica::state_machine::{Apply, Changed, Effect, Product, Record, StateMachine};

const B: u64 = 48;

fn libmxl() -> PathBuf {
    let path = PathBuf::from(
        std::env::var("SAMPLEZ_TEST_LIBMXL").unwrap_or_else(|_| "/opt/mxl/lib/libmxl.so".into()),
    );
    assert!(path.is_file(), "libmxl not found at {}", path.display());
    path
}

/// An MXL domain on `/dev/shm`, removed on drop.
struct Domain(PathBuf);

impl Domain {
    fn new() -> Domain {
        // The process id alone repeats across containers sharing the host's
        // /dev/shm.
        let dir = PathBuf::from("/dev/shm").join(format!(
            "samplez-bridge-{}-{:016x}",
            std::process::id(),
            random_id().expect("a random id")
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir(&dir).unwrap();
        Domain(dir)
    }
}

impl Drop for Domain {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn wait_for(what: &str, mut f: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !f() {
        assert!(Instant::now() < deadline, "{what} within 10 s");
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Output 0 of `engine` takes its commit start. Requested until it does,
/// as the replica's supervisor does on every tick: a block withheld for a
/// cause, such as one skipped on a loaded machine, drops a request the
/// output has not taken yet.
fn start_committing(engine: &Engine) {
    wait_for("the commit start taken", || {
        engine.commit_from(0, 0).unwrap();
        !matches!(engine.standing(0), Some(Standing::Idle { .. }) | None)
    });
}

/// A replicated engine of three voters, one input whose flow nobody
/// writes, one output; its status channel holds `changes`.
fn bridge(domain: &Domain, changes: usize) -> (Arc<Engine>, EngineAudio) {
    bridge_on(
        domain,
        changes,
        [
            "5fbec3b1-1b0b-417e-a9f4-a7b1f1fd2b8a",
            "8f2b8f6e-0d8a-4b8e-9d55-2f4c1f6f7f01",
        ],
    )
}

/// [`bridge`] with input and output flows `flows`.
fn bridge_on(domain: &Domain, changes: usize, flows: [&str; 2]) -> (Arc<Engine>, EngineAudio) {
    let v = serde_json::json!({
        "blockSize": B,
        "readerMarginSamples": 960,
        "libmxl": libmxl(),
        "domains": [{ "name": "d", "path": domain.0 }],
        "inputs": [{ "name": "in0", "domain": "d", "flowId": flows[0], "channels": 1 }],
        "outputs": [{ "name": "out0", "domain": "d", "flowId": flows[1], "label": "bridge",
                      "group": "samplez-test", "role": "Audio 0", "channels": 1 }],
        "matrix": [[1.0]],
        "rt": { "rtCpu": "none" },
    });
    bridge_of(&v, changes)
}

/// [`bridge`] of configuration `v`.
fn bridge_of(v: &serde_json::Value, changes: usize) -> (Arc<Engine>, EngineAudio) {
    let timing = Timing {
        margin: 960,
        ..Timing::defaults(B)
    };
    bridge_timed(v, changes, &timing)
}

/// [`bridge_of`] with contact's timers `timing`.
fn bridge_timed(
    v: &serde_json::Value,
    changes: usize,
    timing: &Timing,
) -> (Arc<Engine>, EngineAudio) {
    bridge_config(Config::parse(&v.to_string()).unwrap(), changes, timing)
}

/// [`bridge_timed`] of configuration `config`.
fn bridge_config(config: Config, changes: usize, timing: &Timing) -> (Arc<Engine>, EngineAudio) {
    let (reports, _) = std::sync::mpsc::sync_channel(64);
    let (status_tx, status_rx) = std::sync::mpsc::sync_channel(changes);
    let (hash_tx, hash_rx) = std::sync::mpsc::sync_channel(1 << 10);
    let process = samplez::rt::setup_process(&config.rt);
    let replication = Replication {
        voters: 3,
        reports,
        statuses: Some(status_tx),
        hashes: Some(hash_tx),
    };
    let engine = Arc::new(Engine::start_replicated(config, process, None, replication).unwrap());
    wait_for("outputs realised", || {
        engine.status().outputs.iter().all(|o| o.realised)
    });
    let audio = EngineAudio::new(engine.clone(), status_rx, hash_rx, timing);
    (engine, audio)
}

#[test]
fn reports_carry_every_recent_status_though_the_change_channel_overflows() {
    let domain = Domain::new();
    // Room for one change: nearly every change is lost on the way.
    let (engine, audio) = bridge(&domain, 1);
    // An output commits from its commit start: before it, its blocks
    // take no status.
    start_committing(&engine);
    // The window: D + w + 2p at 48 kHz, one more block.
    let window = (22 * 48u64).div_ceil(B) + 1;
    // Until the engine has a status word for every block of a window and
    // the channel lost changes: however long start-up and the commit
    // start take on a loaded machine.
    wait_for("a window of status words and changes lost", || {
        let progress = engine.progress().unwrap();
        progress.status_changes_lost > 0
            && progress.processed.is_some_and(|p| {
                p + 1 >= window && (p + 1 - window..=p).all(|k| engine.block_status(0, k).is_some())
            })
    });
    let sample = audio.sample();
    let processed = sample.own.processed.expect("blocks computed");
    let progress = engine.progress().unwrap();
    assert!(progress.processed >= Some(processed));
    assert!(
        sample.status_changes_lost > 0,
        "the channel had room for every change: the test proves nothing"
    );
    let runs = &sample.own.statuses[0];
    for k in processed + 1 - window..=processed {
        assert!(
            status_of(runs, k).is_some(),
            "block {k} of the window {}..={processed} has no status: {runs:?}",
            processed + 1 - window
        );
    }
    assert!(!sample.own.clock.step_fence);
}

#[test]
fn entries_reach_the_engine_by_log_id_once_committed() {
    let domain = Domain::new();
    let (engine, audio) = bridge(&domain, 1 << 16);
    wait_for("a block computed", || {
        engine.progress().unwrap().processed.is_some()
    });
    let processed = engine.progress().unwrap().processed.unwrap();
    let at_index = (processed + 200) * B;
    let consumed = || engine.counters().entries_consumed.load(Ordering::Relaxed);
    let before = consumed();
    audio.appended(7, at_index, &[Entry::InputDown { slot: 0 }]);
    std::thread::sleep(Duration::from_millis(30));
    assert_eq!(consumed(), before, "appended, not yet handed");
    audio.committed(7);
    wait_for("the entry taken by the RT thread", || {
        consumed() == before + 1
    });
    assert_eq!(engine.counters().command_late.load(Ordering::Relaxed), 0);
}

#[test]
fn an_unresolved_entry_the_engine_has_no_room_for_is_refused() {
    let domain = Domain::new();
    let (_engine, audio) = bridge(&domain, 1 << 16);
    let at = 1 << 40;
    let given = (1..=200).take_while(|&i| audio.unresolved(i, at)).count();
    assert!(
        (1..200).contains(&given),
        "{given} unresolved entries taken: the engine has room for a bounded number"
    );
}

#[test]
fn a_block_without_a_status_word_is_reported_withheld() {
    use samplez::blocks::{Cause, Kind};
    let domain = Domain::new();
    // No commit start: the output's blocks take no status word.
    let (engine, audio) = bridge(&domain, 1 << 16);
    wait_for("a block computed", || {
        engine.progress().unwrap().processed.is_some()
    });
    std::thread::sleep(Duration::from_millis(50));
    let sample = audio.sample();
    let processed = sample.own.processed.unwrap();
    assert_eq!(engine.block_status(0, processed), None);
    let reported = status_of(&sample.own.statuses[0], processed).expect("reported");
    assert_eq!(
        (reported.kind, reported.cause),
        (Kind::Withheld, Cause::Skip)
    );
}

#[test]
fn an_entry_the_engine_refuses_is_counted_in_every_sample() {
    let domain = Domain::new();
    let (_engine, audio) = bridge(&domain, 1 << 16);
    assert_eq!(audio.sample().entries_refused, 0);
    // Off a block start, as a lease expiry from an older leader derives
    // under a block size that does not divide the fallback lead: taken
    // at the next one, which keeps the log's order.
    audio.appended(3, 48_001, &[Entry::InputDown { slot: 0 }]);
    assert_eq!(audio.sample().entries_refused, 0);
    // Not above the last log id: the engine refuses the batch.
    audio.appended(3, 48_048, &[Entry::InputDown { slot: 0 }]);
    assert_eq!(audio.sample().entries_refused, 1);
}

/// An engine entry the engine refuses is left out of its record before
/// the engine sees it, and counted; the rest of the record is appended.
/// Unlike a refused batch it stops no writes: every replica of the key
/// leaves it out alike.
#[test]
fn a_derived_entry_the_engine_refuses_is_left_out_and_counted() {
    let domain = Domain::new();
    let (engine, audio) = bridge(&domain, 1 << 16);
    wait_for("a block computed", || {
        engine.progress().unwrap().processed.is_some()
    });
    let at = (engine.progress().unwrap().processed.unwrap() + 100) * B;
    let consumed = || engine.counters().entries_consumed.load(Ordering::Relaxed);
    let before = consumed();
    // No input slot 5, and a gain beyond the engine's bound.
    let entries = [
        Entry::InputDown { slot: 5 },
        Entry::Gain {
            input: 0,
            output: 0,
            gain: f32::INFINITY,
            fade: None,
        },
        Entry::Gain {
            input: 0,
            output: 0,
            gain: 0.5,
            fade: None,
        },
    ];
    audio.appended(3, at, &entries);
    audio.committed(3);
    let sample = audio.sample();
    assert_eq!(
        (sample.entries_filtered, sample.entries_refused),
        (2, 0),
        "two left out, the batch taken"
    );
    wait_for("the rest taken by the RT thread", || {
        consumed() == before + 1
    });
    wait_for("its index passed", || {
        engine.progress().unwrap().processed.unwrap() > at / B + 480 / B
    });
    let copy = engine.copy_core(Duration::from_secs(2)).unwrap();
    assert_eq!(copy.core.gain(0, 0), 0.5);
}

/// Limiter parameters out of range are clamped into it, as a rebuild
/// clamps them in the product state, so a live replica and a rebuilt one
/// hold the same; counted as replaced.
#[test]
fn limiter_parameters_out_of_range_are_clamped() {
    let domain = Domain::new();
    let v = serde_json::json!({
        "blockSize": B,
        "readerMarginSamples": 960,
        "libmxl": libmxl(),
        "domains": [{ "name": "d", "path": domain.0 }],
        "inputs": [{ "name": "in0", "domain": "d",
                     "flowId": "5fbec3b1-1b0b-417e-a9f4-a7b1f1fd2b8a", "channels": 1 }],
        "outputs": [{ "name": "out0", "domain": "d",
                      "flowId": "8f2b8f6e-0d8a-4b8e-9d55-2f4c1f6f7f01", "label": "bridge",
                      "group": "samplez-test", "role": "Audio 0", "channels": 1,
                      "limiter": true }],
        "matrix": [[1.0]],
        "rt": { "rtCpu": "none" },
    });
    let (engine, audio) = bridge_of(&v, 1 << 16);
    wait_for("a block computed", || {
        engine.progress().unwrap().processed.is_some()
    });
    let at = (engine.progress().unwrap().processed.unwrap() + 100) * B;
    let params = samplez_dsp::LimiterParams {
        enabled: true,
        ceiling_db: 3.0,
        release_ms: 50.0,
    };
    audio.appended(3, at, &[Entry::Limiter { output: 0, params }]);
    audio.committed(3);
    assert_eq!(audio.sample().entries_filtered, 1);
    wait_for("its index passed", || {
        engine.progress().unwrap().processed.unwrap() > at / B + 2
    });
    let copy = engine.copy_core(Duration::from_secs(2)).unwrap();
    assert_eq!(copy.core.limiter(0), params.clamped());
    assert_eq!(params.clamped().unwrap().ceiling_db, 0.0);
}

/// Output strip parameters out of range are clamped into it, as a
/// rebuild clamps them in the product state, so a live replica and a
/// rebuilt one hold the same; counted as replaced. A product state naming
/// them, and parameters of an output the engine lacks, is rebuilt with
/// those clamped and these left out. Fails with the clamped form of
/// `Entry::OutputStrip` dropped from `EngineAudio::admitted`, which
/// leaves the neutral trim of 0 dB, or with the state's output strips
/// left unfiltered, which the engine refuses whole.
#[test]
fn output_strip_parameters_out_of_range_are_clamped() {
    let domain = Domain::new();
    let flow = "5fbec3b1-1b0b-417e-a9f4-a7b1f1fd2b8a";
    let v = serde_json::json!({
        "blockSize": B,
        "readerMarginSamples": 960,
        "libmxl": libmxl(),
        "domains": [{ "name": "d", "path": domain.0 }],
        "inputs": [{ "name": "in0", "domain": "d", "flowId": flow, "channels": 1 }],
        "outputs": [{ "name": "out0", "domain": "d",
                      "flowId": "8f2b8f6e-0d8a-4b8e-9d55-2f4c1f6f7f01", "label": "bridge",
                      "group": "samplez-test", "role": "Audio 0", "channels": 1,
                      "strip": true }],
        "matrix": [[1.0]],
        "rt": { "rtCpu": "none" },
    });
    let (engine, audio) = bridge_of(&v, 1 << 16);
    let processed = || engine.progress().and_then(|p| p.processed);
    wait_for("a block computed", || processed().is_some());
    let at = (processed().unwrap() + 100) * B;
    let loud = samplez_dsp::StripParam::Trim { db: 30.0 };
    let clamped = samplez_dsp::StripParam::Trim { db: 20.0 };
    assert_eq!(loud.clamped(), Some(clamped));
    audio.appended(
        3,
        at,
        &[Entry::OutputStrip {
            output: 0,
            param: loud,
        }],
    );
    audio.committed(3);
    assert_eq!(audio.sample().entries_filtered, 1);
    wait_for("its index passed", || processed().unwrap() > at / B + 2);
    let copy = engine.copy_core(Duration::from_secs(2)).unwrap();
    // Settled on silence, the strip held trims as one set to the clamped
    // value does.
    let mut held = copy.core.output_strip(0).expect("an output strip").clone();
    let mut want = samplez_dsp::Strip::new(1, held.ramp());
    assert!(want.set(clamped));
    held.advance(1 << 20);
    want.advance(1 << 20);
    let (mut a, mut b) = ([0.05f32; 48], [0.05f32; 48]);
    held.process(&mut a, 48);
    want.process(&mut b, 48);
    assert_eq!(a, b);
    let state = samplez::ProductState {
        gains: vec![vec![1.0]],
        up: vec![true],
        flows: vec![Some(flow.to_owned())],
        strips: vec![Vec::new()],
        output_strips: vec![vec![loud], vec![clamped]],
        last_id: 3,
        ..Default::default()
    };
    audio.drop_engine();
    assert!(audio.rebuild_engine(&state, 0), "not rebuilt");
}

/// Tone parameters out of range are clamped into it, and a level that is
/// not finite replaced by the default, as a rebuild replaces them in the
/// product state, so a live replica and a rebuilt one hold the same;
/// counted as replaced. The engine's generator computes the samples of
/// one that took `ToneParams::admitted` of each entry at its index, which
/// the state machine follows the tone ramps with: the bridge and the
/// state machine cannot drift apart. Fails with the `Entry::Tone` arm
/// dropped from `EngineAudio::admitted`'s clamped forms, or its neutral
/// form other than the default.
#[test]
fn tone_parameters_out_of_range_are_clamped() {
    let domain = Domain::new();
    let v = serde_json::json!({
        "blockSize": B,
        "readerMarginSamples": 960,
        "libmxl": libmxl(),
        "domains": [{ "name": "d", "path": domain.0 }],
        "inputs": [{ "name": "tone", "tone": {}, "channels": 1 }],
        "outputs": [{ "name": "out0", "domain": "d",
                      "flowId": "8f2b8f6e-0d8a-4b8e-9d55-2f4c1f6f7f01", "label": "bridge",
                      "group": "samplez-test", "role": "Audio 0", "channels": 1 }],
        "matrix": [[1.0]],
        "rt": { "rtCpu": "none" },
    });
    let (engine, audio) = bridge_of(&v, 1 << 16);
    wait_for("a block computed", || {
        engine.progress().unwrap().processed.is_some()
    });
    let at = (engine.progress().unwrap().processed.unwrap() + 100) * B;
    let p = |frequency_hz, level_db, ident| samplez_dsp::ToneParams {
        frequency_hz,
        level_db,
        ident,
    };
    // +6 dBFS at 5 Hz, then a NaN level.
    let sent = [
        (at, p(5, 6.0, true)),
        (at + 10 * B, p(440, f32::NAN, false)),
    ];
    for (id, &(at, params)) in sent.iter().enumerate() {
        let entry = Entry::Tone {
            slot: 0,
            frequency_hz: params.frequency_hz,
            level_db: params.level_db,
            ident: params.ident,
        };
        audio.appended(id as u64 + 3, at, &[entry]);
        audio.committed(id as u64 + 3);
    }
    assert_eq!(audio.sample().entries_filtered, 2);
    assert_eq!(sent[0].1.admitted(), p(20, 0.0, true));
    assert_eq!(sent[1].1.admitted(), samplez_dsp::ToneParams::DEFAULT);
    let last = sent[1].0;
    wait_for("its index passed", || {
        engine.progress().unwrap().processed.unwrap() > last / B + 2
    });
    let copy = engine.copy_core(Duration::from_secs(2)).unwrap();
    let mut held = *copy.core.tone(0).expect("a tone generator");
    let mut want = samplez_dsp::ToneRamps::default();
    for &(at, params) in &sent {
        assert!(want.set(at, params.admitted(), 480));
    }
    let mut followed = samplez_dsp::Tone::new(1, 48_000, 480);
    assert!(followed.resume(want));
    // Through the ramps the entries started and past them.
    let from = (copy.k0 + 1) * B;
    let frames = 960;
    let (mut a, mut b) = (vec![0.0; frames], vec![0.0; frames]);
    held.process(from, &mut a, frames);
    followed.process(from, &mut b, frames);
    for (i, (x, y)) in a.iter().zip(&b).enumerate() {
        let n = from + i as u64;
        assert_eq!(x.to_bits(), y.to_bits(), "at {n}");
    }
}

/// A delay beyond an input's delay line is replaced by none, as a
/// rebuild replaces it in the product state; counted as replaced.
#[test]
fn a_delay_beyond_the_line_is_replaced_by_none() {
    let domain = Domain::new();
    let v = serde_json::json!({
        "blockSize": B,
        "readerMarginSamples": 960,
        "libmxl": libmxl(),
        "domains": [{ "name": "d", "path": domain.0 }],
        "inputs": [{ "name": "in0", "domain": "d",
                     "flowId": "5fbec3b1-1b0b-417e-a9f4-a7b1f1fd2b8a", "channels": 1,
                     "maxDelaySamples": 480 }],
        "outputs": [{ "name": "out0", "domain": "d",
                      "flowId": "8f2b8f6e-0d8a-4b8e-9d55-2f4c1f6f7f01", "label": "bridge",
                      "group": "samplez-test", "role": "Audio 0", "channels": 1 }],
        "matrix": [[1.0]],
        "rt": { "rtCpu": "none" },
    });
    let (engine, audio) = bridge_of(&v, 1 << 16);
    wait_for("a block computed", || {
        engine.progress().unwrap().processed.is_some()
    });
    let at = (engine.progress().unwrap().processed.unwrap() + 100) * B;
    audio.appended(
        3,
        at,
        &[Entry::Delay {
            slot: 0,
            samples: 240,
        }],
    );
    audio.committed(3);
    let at2 = at + 10 * B;
    audio.appended(
        4,
        at2,
        &[Entry::Delay {
            slot: 0,
            samples: 481,
        }],
    );
    audio.committed(4);
    assert_eq!(audio.sample().entries_filtered, 1);
    wait_for("its index passed", || {
        engine.progress().unwrap().processed.unwrap() > at2 / B + 2
    });
    let copy = engine.copy_core(Duration::from_secs(2)).unwrap();
    assert_eq!(copy.core.delay_taps(0).unwrap().to, 0);
}

/// An output delay beyond the output's delay line is replaced by none, as
/// a rebuild replaces it in the product state; counted as replaced. A
/// product state naming such a delay, and one of an output the engine
/// lacks, is rebuilt with the first replaced and the second left out.
/// Fails with no neutral form of `Entry::OutputDelay` in
/// `EngineAudio::admitted`, which leaves the entry out and the delay at
/// 240, or with the state's output delays left unfiltered, which the
/// engine refuses whole.
#[test]
fn an_output_delay_beyond_the_line_is_replaced_by_none() {
    let domain = Domain::new();
    let flow = "5fbec3b1-1b0b-417e-a9f4-a7b1f1fd2b8a";
    let v = serde_json::json!({
        "blockSize": B,
        "readerMarginSamples": 960,
        "libmxl": libmxl(),
        "domains": [{ "name": "d", "path": domain.0 }],
        "inputs": [{ "name": "in0", "domain": "d", "flowId": flow, "channels": 1 }],
        "outputs": [{ "name": "out0", "domain": "d",
                      "flowId": "8f2b8f6e-0d8a-4b8e-9d55-2f4c1f6f7f01", "label": "bridge",
                      "group": "samplez-test", "role": "Audio 0", "channels": 1,
                      "maxDelaySamples": 480 }],
        "matrix": [[1.0]],
        "rt": { "rtCpu": "none" },
    });
    let (engine, audio) = bridge_of(&v, 1 << 16);
    wait_for("a block computed", || {
        engine.progress().unwrap().processed.is_some()
    });
    let at = (engine.progress().unwrap().processed.unwrap() + 100) * B;
    let delay = |samples| Entry::OutputDelay { output: 0, samples };
    audio.appended(3, at, &[delay(240)]);
    audio.committed(3);
    let at2 = at + 10 * B;
    audio.appended(4, at2, &[delay(481)]);
    audio.committed(4);
    assert_eq!(audio.sample().entries_filtered, 1);
    wait_for("its index passed", || {
        engine.progress().unwrap().processed.unwrap() > at2 / B + 2
    });
    let copy = engine.copy_core(Duration::from_secs(2)).unwrap();
    let taps = copy.core.output_delay_taps(0).expect("output 0's line");
    assert_eq!(taps.to, 0);
    let state = samplez::ProductState {
        gains: vec![vec![1.0]],
        up: vec![true],
        flows: vec![Some(flow.to_owned())],
        strips: vec![Vec::new()],
        output_delays: vec![481, 7],
        last_id: 4,
        ..Default::default()
    };
    audio.drop_engine();
    assert!(audio.rebuild_engine(&state, 0), "not rebuilt");
}

/// A pre-strip meter switched on for an input configured without one is
/// replaced by off, as a rebuild replaces it in the product state;
/// counted as replaced, while one switched on for an input with one
/// passes. A product state naming such a meter, and one of a slot the
/// engine lacks, is rebuilt with the first switched off and the second
/// left out. Fails with no neutral form of `Entry::PreStripMeter` in
/// `EngineAudio::admitted`, which leaves the entry out uncounted, or
/// with the state's pre-strip meters left unfiltered, which the engine
/// refuses whole.
#[test]
fn a_pre_strip_meter_without_the_capability_is_replaced_by_off() {
    let domain = Domain::new();
    let flow = |n: u8| format!("5fbec3b1-1b0b-417e-a9f4-a7b1f1fd2b{n:02x}");
    let v = serde_json::json!({
        "blockSize": B,
        "readerMarginSamples": 960,
        "libmxl": libmxl(),
        "domains": [{ "name": "d", "path": domain.0 }],
        "inputs": [{ "name": "in0", "domain": "d", "flowId": flow(0), "channels": 1,
                     "preStripMeter": true },
                   { "name": "in1", "domain": "d", "flowId": flow(1), "channels": 1 }],
        "outputs": [{ "name": "out0", "domain": "d",
                      "flowId": "8f2b8f6e-0d8a-4b8e-9d55-2f4c1f6f7f01", "label": "bridge",
                      "group": "samplez-test", "role": "Audio 0", "channels": 1 }],
        "matrix": [[1.0], [1.0]],
        "rt": { "rtCpu": "none" },
    });
    let (engine, audio) = bridge_of(&v, 1 << 16);
    wait_for("a block computed", || {
        engine.progress().unwrap().processed.is_some()
    });
    let at = (engine.progress().unwrap().processed.unwrap() + 100) * B;
    let set = |slot| Entry::PreStripMeter {
        slot,
        enabled: true,
    };
    audio.appended(3, at, &[set(0), set(1)]);
    audio.committed(3);
    assert_eq!(audio.sample().entries_filtered, 1);
    let state = samplez::ProductState {
        gains: vec![vec![1.0], vec![1.0]],
        up: vec![true, true],
        flows: vec![Some(flow(0)), Some(flow(1))],
        strips: vec![Vec::new(), Vec::new()],
        pre_strip_meters: vec![true, true, true],
        last_id: 3,
        ..Default::default()
    };
    audio.drop_engine();
    assert!(audio.rebuild_engine(&state, 0), "not rebuilt");
}

/// A `LoudnessRun` or loudness reset of a meter the engine lacks is left
/// out of a record and counted, one of its own meter passes through; a
/// product state naming meters beyond the engine's rebuilds it with those
/// left out, its own meter paused as the state says.
#[test]
fn a_loudness_entry_of_a_meter_the_engine_lacks_is_left_out() {
    let domain = Domain::new();
    let (engine, audio) = bridge(&domain, 1 << 12);
    let processed = || engine.progress().and_then(|p| p.processed);
    wait_for("a block computed", || processed().is_some());
    let core = || loop {
        match engine.copy_core(Duration::from_secs(2)) {
            Err(samplez::CopyError::Passed { .. }) => continue,
            c => break c.unwrap(),
        }
    };
    let at = (processed().unwrap() + 100) * B;
    let run = |meter, running| Entry::LoudnessRun { meter, running };
    let reset = Entry::ResetLoudness { meter: 1 };
    audio.appended(1, at, &[run(0, false), run(1, false), reset]);
    audio.committed(1);
    assert_eq!(audio.sample().entries_filtered, 2);
    wait_for("its index passed", || processed().unwrap() > at / B + 2);
    assert!(core().core.meter_paused(0));
    let state = samplez::ProductState {
        limiters: Vec::new(),
        delays: Vec::new(),
        tones: Vec::new(),
        tone_ramps: Vec::new(),
        gains: vec![vec![1.0]],
        up: vec![true],
        flows: vec![Some("5fbec3b1-1b0b-417e-a9f4-a7b1f1fd2b8a".to_owned())],
        outputs: Vec::new(),
        pre_strip_meters: Vec::new(),
        loudness_running: vec![false, true, false],
        strips: vec![Vec::new()],
        ducks: Vec::new(),
        masks: Vec::new(),
        in_flight: Default::default(),
        pending: Vec::new(),
        fading: Vec::new(),
        last_id: 1,
        ..Default::default()
    };
    audio.drop_engine();
    assert!(audio.rebuild_engine(&state, 0), "rebuilt");
    assert!(core().core.meter_paused(0));
    let mut state = state;
    state.loudness_running = vec![true, false];
    state.last_id = 2;
    audio.drop_engine();
    assert!(audio.rebuild_engine(&state, 0), "rebuilt running");
    assert!(!core().core.meter_paused(0));
}

/// Ramps in flight that the engine refuses are filtered as the live
/// filter filters entries, so the rebuild is taken: a fade-in and a
/// crossfade of a slot beyond the engine's are left out, a depth ramp
/// and depth changes from a depth the engine refuses are dropped, and a
/// mask change the engine refuses, on a column that does not duck, is
/// taken as 0, the mask the state's own refused mask becomes.
/// Unfiltered, the engine refuses each state whole.
#[test]
fn ramps_in_flight_the_engine_refuses_are_filtered_from_a_rebuild() {
    let domain = Domain::new();
    let (engine, audio) = bridge(&domain, 1 << 12);
    let processed = || engine.progress().and_then(|p| p.processed);
    wait_for("a block computed", || processed().is_some());
    let at = processed().unwrap() * B;
    let base = samplez::ProductState {
        limiters: Vec::new(),
        delays: Vec::new(),
        tones: Vec::new(),
        tone_ramps: Vec::new(),
        gains: vec![vec![1.0]],
        up: vec![true],
        flows: vec![Some("5fbec3b1-1b0b-417e-a9f4-a7b1f1fd2b8a".to_owned())],
        outputs: Vec::new(),
        pre_strip_meters: Vec::new(),
        loudness_running: Vec::new(),
        strips: vec![Vec::new()],
        ducks: Vec::new(),
        masks: Vec::new(),
        in_flight: samplez::InFlight::default(),
        pending: Vec::new(),
        fading: Vec::new(),
        last_id: 0,
        ..Default::default()
    };
    let mut fade_ins = base.clone();
    fade_ins.in_flight.fade_ins = vec![Some(at), Some(at)];
    let mut crossfades = base.clone();
    crossfades.in_flight.crossfades = vec![None, Some((at, None))];
    let mut depths = base.clone();
    let from_99 = samplez::Fade {
        from: 99.0,
        start: at,
        len: 480,
    };
    depths.in_flight.depths = vec![vec![Some(from_99)]];
    let mut depth_changes = base.clone();
    depth_changes.in_flight.depth_changes = vec![(0, 0, 99.0, vec![(at, 0.0)])];
    let mut masks = base.clone();
    masks.masks = vec![vec![1]];
    masks.in_flight.masks = vec![(0, 0, 0, vec![(at, 1)])];
    for (what, state) in [
        ("fade-ins", &fade_ins),
        ("crossfades", &crossfades),
        ("depths", &depths),
        ("depth changes", &depth_changes),
        ("masks", &masks),
    ] {
        assert!(
            engine
                .install_product(state, 0, Duration::from_secs(2))
                .is_err(),
            "the engine takes unfiltered {what}"
        );
        audio.drop_engine();
        assert!(audio.rebuild_engine(state, 0), "{what} filtered: rebuilt");
    }
}

/// Of the `InputUp`s and `Route`s of one record whose slots lie in two
/// input domains, the engine builds one generation: those of the domain
/// of the lowest slot stay, the others are left out.
#[test]
fn a_record_raising_inputs_of_two_domains_keeps_the_lowest_slots_domain() {
    let (d0, d1) = (Domain::new(), Domain::new());
    let v = serde_json::json!({
        "blockSize": B,
        "readerMarginSamples": 960,
        "libmxl": libmxl(),
        "domains": [{ "name": "a", "path": d0.0 }, { "name": "b", "path": d1.0 }],
        "inputs": [
            { "name": "in0", "domain": "b", "flowId": "5fbec3b1-1b0b-417e-a9f4-a7b1f1fd4a00", "channels": 1 },
            { "name": "in1", "domain": "a", "flowId": "5fbec3b1-1b0b-417e-a9f4-a7b1f1fd4a01", "channels": 1 },
            { "name": "in2", "domain": "a", "flowId": "5fbec3b1-1b0b-417e-a9f4-a7b1f1fd4a02", "channels": 1 },
        ],
        "outputs": [{ "name": "out0", "domain": "a", "flowId": "8f2b8f6e-0d8a-4b8e-9d55-2f4c1f6f7f20",
                      "label": "domains", "group": "samplez-test", "role": "Audio 0", "channels": 1 }],
        "matrix": [[1.0], [1.0], [1.0]],
        "rt": { "rtCpu": "none" },
    });
    let (engine, audio) = bridge_of(&v, 1 << 12);
    wait_for("a block computed", || {
        engine.progress().unwrap().processed.is_some()
    });
    let at = (engine.progress().unwrap().processed.unwrap() + 100) * B;
    let up = |slot| Entry::InputUp { slot };
    assert!(engine.admits(&[up(2), up(1), up(0)]).is_err());
    audio.appended(4, at, &[up(2), up(1), up(0)]);
    audio.committed(4);
    // Slot 0's domain, b, stays, though slots 1 and 2 of domain a come
    // first in the record.
    let sample = audio.sample();
    assert_eq!((sample.entries_filtered, sample.entries_refused), (2, 0));
}

#[test]
fn the_supervisor_moves_the_engines_blocks_through_the_bridge() {
    use samplez::blocks::{Cause, Kind, Ranks};
    let domain = Domain::new();
    let (engine, audio) = bridge(&domain, 1 << 16);
    audio.ranks(Ranks::flat(3));
    audio.fence(u64::MAX);
    start_committing(&engine);
    // Nobody writes the input: every block is degraded and held at the
    // rank.
    let held = |audio: &EngineAudio| {
        let p = engine.progress().unwrap().processed?;
        (p.saturating_sub(4)..=p)
            .find(|&k| audio.status(0, k).is_some_and(|s| s.kind == Kind::Held))
    };
    // A failure names what the engine computed instead: one seen on CI
    // could not be reproduced.
    let deadline = Instant::now() + Duration::from_secs(10);
    while held(&audio).is_none() {
        if Instant::now() >= deadline {
            let p = engine.progress().unwrap().processed.unwrap_or(0);
            let kinds: Vec<_> = (p.saturating_sub(8)..=p)
                .map(|k| (k, audio.status(0, k).map(|s| (s.kind, s.cause, s.rank))))
                .collect();
            let s = engine.status();
            panic!(
                "no held block within 10 s: statuses {kinds:?}, input {:?}, standing {:?}",
                s.inputs[0],
                audio.sample().own.standing
            );
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    let k = held(&audio).unwrap();
    assert_eq!(audio.status(0, k).unwrap().rank, 3);
    assert!(matches!(
        audio.sample().own.standing[..],
        [Standing::Committing { .. }]
    ));
    assert!(audio.commit_through(0, k, 0b10, None));
    wait_for("committed through", || {
        audio
            .status(0, k)
            .is_some_and(|s| s.kind == Kind::Committed && s.on_silence_of == 0b10)
    });
    wait_for("a later held block", || held(&audio).is_some_and(|j| j > k));
    let j = held(&audio).unwrap();
    let s = audio.withhold(0, j, Cause::HoldCap).unwrap();
    assert_eq!((s.kind, s.cause), (Kind::Withheld, Cause::HoldCap));
    wait_for("withdrawn", || {
        matches!(
            audio.sample().own.standing[..],
            [Standing::Withdrawn { since }] if since > k
        )
    });
}

/// A report says which inputs the engine reads: one whose flow nobody
/// writes is unreadable once its first generation could not attach it,
/// which counts against it in input liveness, not left out.
#[test]
fn a_report_names_an_input_nobody_writes_unreadable() {
    let domain = Domain::new();
    let (_engine, audio) = bridge(&domain, 1 << 12);
    wait_for("the input reported unreadable", || {
        audio.sample().own.unreadable == 1
    });
    assert_eq!(audio.sample().own.readable, 0);
}

/// Reports carry each output's latest page records, an idle output's
/// too: uncommitted and without digest while it gives no status, and once
/// it commits with the degradation its blocks' statuses show.
#[test]
fn reports_carry_the_latest_page_hashes() {
    let domain = Domain::new();
    let (engine, audio) = bridge(&domain, 1 << 16);
    wait_for("an idle output's page hashed", || {
        !audio.sample().own.pages.is_empty()
    });
    let idle = audio.sample().own.pages;
    assert!(idle.len() <= PAGES_REPORTED, "{idle:?}");
    assert!(
        idle.iter()
            .all(|p| !p.committed && !p.degraded && p.digest.is_none()),
        "{idle:?}"
    );
    engine.set_fence(u64::MAX).unwrap();
    start_committing(&engine);
    // Read as the records arrive: a block's status is gone once its slot
    // is reused.
    let blocks = |q: u64| q * PAGE / B..=((q + 1) * PAGE - 1) / B;
    let mut checked = 0;
    let deadline = Instant::now() + Duration::from_secs(10);
    while checked < 3 {
        assert!(
            Instant::now() < deadline,
            "{checked} pages with statuses in 10 s"
        );
        for page in audio.sample().own.pages {
            let statuses: Vec<_> = blocks(page.page)
                .map(|k| engine.block_status(0, k))
                .collect();
            if statuses.iter().any(Option::is_none) {
                continue;
            }
            let digests: Vec<Option<u64>> = statuses.iter().map(|s| s.unwrap().digest).collect();
            let degraded = digests.iter().any(|d| d.is_some_and(|d| d != HEALTHY));
            assert_eq!(page.degraded, degraded, "{page:?} {statuses:?}");
            assert_eq!(page.digest, page_digest(digests), "{page:?} {statuses:?}");
            checked += 1;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// A sample drains the engine's page-hash and status-change channels into
/// what every sample reads: a second caller, such as a product reading
/// metrics, takes no page record from contact's next sample.
#[test]
fn a_second_caller_takes_no_page_record_from_contacts_sample() {
    let domain = Domain::new();
    let (_engine, audio) = bridge(&domain, 1 << 16);
    let mut checked = 0;
    let deadline = Instant::now() + Duration::from_secs(10);
    while checked < 3 {
        assert!(Instant::now() < deadline, "{checked} pages in 10 s");
        let other = audio.sample().own.pages;
        let contact = audio.sample().own.pages;
        for p in &other {
            // Gone only behind as many newer records of its output.
            let newer = (contact.iter())
                .filter(|c| c.output == p.output && c.page > p.page)
                .count();
            assert!(
                contact.contains(p) || newer == PAGES_REPORTED,
                "{p:?} taken: {contact:?}"
            );
        }
        checked += usize::from(!other.is_empty());
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// The horizon reads the processed block while the engine is dropped: the
/// RT thread keeps moving it without a core, so a dropped replica keeps
/// reporting one, and a rebuild installs a core again.
#[test]
fn a_dropped_engine_keeps_reporting_its_processed_block() {
    let domain = Domain::new();
    let (_engine, audio) = bridge(&domain, 1 << 12);
    let state = samplez::ProductState {
        limiters: Vec::new(),
        delays: Vec::new(),
        tones: Vec::new(),
        tone_ramps: Vec::new(),
        gains: vec![vec![1.0]],
        up: vec![true],
        flows: vec![Some("5fbec3b1-1b0b-417e-a9f4-a7b1f1fd2b8a".to_owned())],
        outputs: Vec::new(),
        pre_strip_meters: Vec::new(),
        loudness_running: Vec::new(),
        strips: vec![Vec::new()],
        ducks: Vec::new(),
        masks: Vec::new(),
        in_flight: Default::default(),
        pending: Vec::new(),
        fading: Vec::new(),
        last_id: 0,
        ..Default::default()
    };
    wait_for("a block processed", || {
        audio.sample().own.processed.is_some()
    });
    audio.drop_engine();
    let dropped_at = audio.sample().own.processed.expect("processed");
    wait_for("blocks processed without a core", || {
        audio
            .sample()
            .own
            .processed
            .is_some_and(|k| k > dropped_at + 4)
    });
    wait_for("the core rebuilt", || audio.rebuild_engine(&state, 0));
}

/// A joiner's replica: go while it says so, its records gone when
/// `missed`.
struct Feed {
    go: bool,
    missed: bool,
}

impl Source for Feed {
    fn entries(&self, _after: u64) -> Result<Vec<(u64, Arc<Record>)>, Missed> {
        if self.missed {
            Err(Missed)
        } else {
            Ok(Vec::new())
        }
    }
    fn go(&self) -> bool {
        self.go
    }
}

/// A resync between two engines through the bridge: the donor's core,
/// encoded, is replayed on the joiner, which hands it over at a block
/// boundary and holds the donor's unresolved entry; told to stop, or
/// without the records after the donor's core, a joiner hands nothing
/// over.
#[test]
fn a_donors_core_is_replayed_and_handed_over_on_the_joiner() {
    let (da, db) = (Domain::new(), Domain::new());
    let (donor, donor_audio) = bridge(&da, 64);
    let (joiner, joiner_audio) = bridge(&db, 64);
    let processed = |e: &Engine| e.progress().and_then(|p| p.processed);
    wait_for("both compute", || {
        processed(&donor).is_some() && processed(&joiner).is_some()
    });
    let at = (processed(&donor).unwrap() + 100_000) * B;
    donor.unresolved(9, at).unwrap();
    let installed = || {
        joiner
            .counters()
            .handovers_installed
            .load(Ordering::Relaxed)
    };
    let core = donor_audio.copy_core().expect("a core");
    let feed = |go, missed| Feed { go, missed };
    let r = joiner_audio.resync(&core, &feed(true, false)).unwrap();
    assert!(r.j >= core.k0, "handed over after {} from {}", r.j, core.k0);
    assert_eq!(r.unresolved, vec![(9, at)]);
    assert_eq!(installed(), 1);
    let core = donor_audio.copy_core().expect("a core");
    assert!(joiner_audio.resync(&core, &feed(false, false)).is_err());
    assert_eq!(installed(), 1, "no hand-over once told to stop");
    let core = donor_audio.copy_core().expect("a core");
    assert!(joiner_audio.resync(&core, &feed(true, true)).is_err());
    assert_eq!(installed(), 1, "no hand-over over a gap");
}

/// A core the joiner's engine cannot take, one of another engine shape
/// (a limiter the joiner's output lacks) or one that does not decode, is
/// refused for good: no core of that donor fits better, so contact
/// rebuilds the joiner from product state rather than asking again.
#[test]
fn a_core_of_another_engine_shape_is_refused_for_good() {
    let (da, db) = (Domain::new(), Domain::new());
    let v = serde_json::json!({
        "blockSize": B,
        "readerMarginSamples": 960,
        "libmxl": libmxl(),
        "domains": [{ "name": "d", "path": da.0 }],
        "inputs": [{ "name": "in0", "domain": "d",
                     "flowId": "5fbec3b1-1b0b-417e-a9f4-a7b1f1fd2b8a", "channels": 1 }],
        "outputs": [{ "name": "out0", "domain": "d",
                      "flowId": "8f2b8f6e-0d8a-4b8e-9d55-2f4c1f6f7f01", "label": "bridge",
                      "group": "samplez-test", "role": "Audio 0", "channels": 1,
                      "limiter": true }],
        "matrix": [[1.0]],
        "rt": { "rtCpu": "none" },
    });
    let (donor, donor_audio) = bridge_of(&v, 64);
    let (joiner, joiner_audio) = bridge(&db, 64);
    let processed = |e: &Engine| e.progress().and_then(|p| p.processed);
    wait_for("both compute", || {
        processed(&donor).is_some() && processed(&joiner).is_some()
    });
    let feed = Feed {
        go: true,
        missed: false,
    };
    let core = donor_audio.copy_core().expect("a core");
    let refused = joiner_audio.resync(&core, &feed);
    assert!(
        matches!(&refused, Err(Failed::Refused(why)) if why.contains("another engine shape")),
        "{refused:?}"
    );
    let garbled = CoreReply {
        core: "{".to_owned(),
        ..core
    };
    let refused = joiner_audio.resync(&garbled, &feed);
    assert!(matches!(refused, Err(Failed::Refused(_))), "{refused:?}");
    assert_eq!(
        joiner
            .counters()
            .handovers_installed
            .load(Ordering::Relaxed),
        0
    );
}

/// A mixer command's record: it ramps the coefficient to `gain` and
/// trims the input's strip by `trim` dB, two engine entries for one log
/// entry.
fn mixer(at_index: u64, gain: f32, trim: f32) -> Record {
    Record {
        at_index,
        entries: vec![
            Entry::Gain {
                input: 0,
                output: 0,
                gain,
                fade: None,
            },
            Entry::Strip {
                slot: 0,
                param: StripParam::Trim { db: trim },
            },
        ],
        generation: false,
    }
}

/// A sine on flow `id`, written block by block as libmxl's clock passes
/// each block, until dropped.
struct Pilot {
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Pilot {
    fn start(domain: &Domain, id: &str) -> Pilot {
        let api = samplez_mxl::load(&libmxl()).unwrap();
        let instance = Instance::new(&api, &domain.0).unwrap();
        let cfg = OutputConfig {
            flow_id: id,
            label: "pilot",
            group: "pilot",
            role: "Audio",
            channels: 1,
            block: B,
            batch: B,
        };
        let Creation::Created { mut writer, .. } = output::create(&instance, &cfg).unwrap() else {
            panic!("pilot flow {id} not created");
        };
        let stop = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&stop);
        let thread = std::thread::spawn(move || {
            let mut next = None;
            let mut data = vec![0.0f32; B as usize];
            while !flag.load(Ordering::Relaxed) {
                let idx = time::timestamp_to_index(&api, time::now(&api));
                if let Some(due) = (idx / B).checked_sub(1) {
                    for k in next.unwrap_or(due)..=due {
                        for (i, v) in data.iter_mut().enumerate() {
                            let n = (k * B + i as u64) % 48;
                            *v = (2.0 * std::f32::consts::PI * n as f32 / 48.0).sin();
                        }
                        writer.write_block(k, &data);
                    }
                    next = Some(due + 1);
                }
                let k = next.unwrap_or(0);
                time::sleep_until(&api, time::index_to_timestamp(&api, (k + 1) * B));
            }
            drop(writer);
            drop(instance);
        });
        Pilot {
            stop,
            thread: Some(thread),
        }
    }
}

impl Drop for Pilot {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(t) = self.thread.take() {
            t.join().unwrap();
        }
    }
}

/// A log entry carrying several engine entries keeps a resynced replica
/// equal to its donor: the joiner learns the log entry, a mixer command
/// of a gain and a strip entry, only from the log after the donor's core,
/// replays it whole and from the hand-over computes the donor's pages
/// through both ramps. A joiner missing either entry computes other
/// pages from the log entry's index on.
#[test]
fn a_command_of_several_entries_keeps_a_resynced_replica_equal() {
    undisturbed(|| resync_after(1));
}

/// A resync while a console is busy: more log entries commit between
/// the donor's core and the replay than the replay holds pending at once.
/// It replays them as it appends them and the joiner computes the
/// donor's pages from the hand-over on.
#[test]
fn a_resync_takes_more_entries_than_it_holds_pending() {
    undisturbed(|| resync_after(100));
}

/// A resync onto a donor whose apply lead is at its cap: half the
/// entries after the donor's core reach the donor's engine after their
/// index, which it reports late and does not apply. The replay takes
/// them as the donor did, so the joiner hands over and computes the
/// donor's pages instead of failing every attempt on the first late
/// entry.
#[test]
fn a_resync_takes_entries_the_donor_applied_late() {
    undisturbed(|| resync_with(20, |id| id % 2 == 1));
}

/// More entries taken late after the core than the engine's control
/// ring holds before the replay computes a block: the replay holds them
/// unresolved without the ring, which only a computed block drains, so
/// a burst of them does not fail the attempt.
#[test]
fn a_resync_takes_more_late_entries_than_the_control_ring_holds() {
    undisturbed(|| resync_with(72, |_| true));
}

/// Runs `scenario` until a run is not disturbed, four times at most.
fn undisturbed(scenario: impl Fn() -> Result<(), String>) {
    let mut seen = Vec::new();
    for _ in 0..3 {
        match scenario() {
            Ok(()) => return,
            Err(why) => {
                eprintln!("run disturbed ({why}): running it again");
                seen.push(why);
            }
        }
    }
    panic!("every run was disturbed: {seen:?}");
}

struct Log(Vec<(u64, Record)>);

impl Source for Log {
    fn entries(&self, after: u64) -> Result<Vec<(u64, Arc<Record>)>, Missed> {
        Ok((self.0.iter())
            .filter(|(i, _)| *i > after)
            .map(|(i, r)| (*i, Arc::new(r.clone())))
            .collect())
    }
    fn go(&self) -> bool {
        true
    }
}

/// A donor's core copied, then the records of `n` mixer commands handed
/// to the donor, each 40 blocks ahead as it applies, which a joiner
/// learns only from its replica's records in its resync.
fn resync_after(n: u64) -> Result<(), String> {
    resync_with(n, |_| false)
}

/// [`resync_after`], the commands `late` names handed to the donor two
/// blocks after their index: its engine reports them late and applies
/// none of them. The last command is handed in time.
fn resync_with(n: u64, late: fn(u64) -> bool) -> Result<(), String> {
    let domain = Domain::new();
    // A second of history: the replay reads from the donor's core on.
    std::fs::write(
        domain.0.join("options.json"),
        r#"{"urn:x-mxl:option:history_duration/v1.0": 1000000000}"#,
    )
    .unwrap();
    let input = "5fbec3b1-1b0b-417e-a9f4-a7b1f1fd2b8d";
    let _pilot = Pilot::start(&domain, input);
    let (donor, donor_audio) = bridge_on(
        &domain,
        1 << 12,
        [input, "8f2b8f6e-0d8a-4b8e-9d55-2f4c1f6f7f04"],
    );
    let (joiner, joiner_audio) = bridge_on(
        &domain,
        1 << 12,
        [input, "8f2b8f6e-0d8a-4b8e-9d55-2f4c1f6f7f05"],
    );
    wait_for("both read the input", || {
        [&donor, &joiner].iter().all(|e| {
            e.status().inputs[0].state == InputState::Attached
                && e.progress().and_then(|p| p.processed).is_some()
        })
    });
    // Past the fade-in from the attach.
    std::thread::sleep(Duration::from_millis(200));
    let silenced = |e: &Engine| e.counters().input_silenced_blocks.load(Ordering::Relaxed);
    let silenced_before = silenced(&donor) + silenced(&joiner);
    let core = donor_audio.copy_core().ok_or("no core copied")?;
    let late_before = donor.counters().command_late.load(Ordering::Relaxed);
    let mut log = Vec::new();
    let mut at = 0;
    let mut behind = 0;
    for id in 1..=n {
        let processed = donor.progress().and_then(|p| p.processed).unwrap();
        let index = if late(id) && id < n {
            // Below the core's block: the donor's engine takes it after
            // the core, late.
            behind += 1;
            (core.k0 - 2) * B
        } else {
            at = (processed + 40) * B;
            at
        };
        let record = mixer(index, 0.5 + (id % 4) as f32 / 10.0, -((id % 7) as f32));
        donor_audio.appended(id, index, &record.entries);
        donor_audio.committed(id);
        log.push((id, record));
        std::thread::sleep(Duration::from_millis(2));
    }
    assert_eq!(donor_audio.sample().entries_refused, 0);
    if behind > 0 {
        wait_for("the donor took the late entries", || {
            donor.counters().command_late.load(Ordering::Relaxed) - late_before >= behind
        });
    }
    let r = joiner_audio
        .resync(&core, &Log(log.clone()))
        .map_err(|e| e.to_string())?;
    // Held unresolved, as the donor holds an entry it took late.
    let taken_late: Vec<u64> = (log.iter())
        .filter(|(_, r)| r.at_index <= core.k0 * B)
        .map(|(id, _)| *id)
        .collect();
    assert_eq!(taken_late.len() as u64, behind);
    for id in taken_late {
        assert!(r.unresolved.iter().any(|u| u.0 == id), "{id} unresolved");
    }
    // Past both ramps, by four pages.
    let ramp = 480;
    let end = (at + ramp) / B + 4 * PAGE / B;
    let (mut pd, mut pj) = (BTreeMap::new(), BTreeMap::new());
    let keep = |pages: &mut BTreeMap<u64, Page>, audio: &EngineAudio| {
        for p in audio.sample().own.pages {
            pages.insert(p.page, p);
        }
    };
    let deadline = Instant::now() + Duration::from_secs(10);
    while [&donor, &joiner]
        .iter()
        .any(|e| e.progress().and_then(|p| p.processed).unwrap_or(0) <= end + PAGE / B)
    {
        assert!(Instant::now() < deadline, "pages within 10 s");
        keep(&mut pd, &donor_audio);
        keep(&mut pj, &joiner_audio);
        std::thread::sleep(Duration::from_millis(5));
    }
    keep(&mut pd, &donor_audio);
    keep(&mut pj, &joiner_audio);
    if silenced(&donor) + silenced(&joiner) > silenced_before {
        return Err("an input block silenced".into());
    }
    let from = ((r.j + 1) * B).div_ceil(PAGE);
    let mut compared = 0;
    for p in from..=end * B / PAGE {
        let (Some(d), Some(j)) = (pd.get(&p), pj.get(&p)) else {
            continue;
        };
        if (d.hash, d.fingerprint) != (j.hash, j.fingerprint) {
            return Err(format!("page {p} differs"));
        }
        if p >= at / PAGE {
            compared += 1;
        }
    }
    if compared < 4 {
        return Err(format!(
            "{compared} pages from the log entry's index compared"
        ));
    }
    assert_eq!(joiner.counters().command_late.load(Ordering::Relaxed), 0);
    Ok(())
}

/// Rows and columns of the large shape: 16 stereo channels, or four
/// inputs of eight legs, to programme, four auxes, four mix-minus and
/// two monitor buses, all stereo.
const ROWS: usize = 32;
const COLUMNS: usize = 22;

/// A scene recall's engine entries: every coefficient of the matrix and
/// every strip parameter of the four strips, each set twice, 1616 for one
/// log entry; the gains scaled by `scale`.
fn scene(scale: f32) -> Vec<Entry> {
    let mut entries = Vec::new();
    for pass in [0.5, 1.0] {
        for input in 0..ROWS {
            for output in 0..COLUMNS {
                entries.push(Entry::Gain {
                    input,
                    output,
                    gain: pass * scene_gain(scale, input, output),
                    fade: None,
                });
            }
        }
        for slot in 0..ROWS / 8 {
            for param in strip_params(pass) {
                entries.push(Entry::Strip { slot, param });
            }
        }
    }
    entries
}

fn scene_gain(scale: f32, input: usize, output: usize) -> f32 {
    scale * ((input * COLUMNS + output) % 7) as f32 / 7.0
}

/// Every parameter of a strip of eight legs.
fn strip_params(pass: f32) -> Vec<StripParam> {
    use samplez_dsp::{BandType, CompParams, EqBand, GateParams};
    let mut params = vec![
        StripParam::Trim { db: -3.0 * pass },
        StripParam::Hpf {
            enabled: true,
            freq: 80.0,
        },
        StripParam::Eq { enabled: true },
        StripParam::Gate(GateParams {
            enabled: true,
            threshold_db: -50.0,
            range_db: 30.0,
            attack_ms: 1.0,
            release_ms: 200.0,
        }),
        StripParam::Comp(CompParams {
            enabled: true,
            threshold_db: -20.0,
            ratio: 4.0,
            attack_ms: 5.0,
            release_ms: 300.0,
            knee_db: 6.0,
            makeup_db: 2.0,
            mix: 1.0,
        }),
        StripParam::DynamicsBeforeEq { enabled: true },
    ];
    for leg in 0..8 {
        params.push(StripParam::LegTrim { leg, db: pass });
        params.push(StripParam::Polarity {
            leg,
            inverted: leg % 2 == 0,
        });
    }
    for band in 0..4 {
        params.push(StripParam::EqBand {
            band,
            value: EqBand {
                kind: BandType::Peak,
                freq: 250.0 * (band + 1) as f32,
                gain_db: 3.0 * pass,
                q: 1.0,
            },
        });
    }
    params
}

/// Every replica takes a run of 64 scene recalls of 1616 engine entries
/// each, as many log entries as the leader stamps ahead, refusing none,
/// and applies the last one whole at its index: a log entry's size is
/// bounded by the engine's shape, not by a count of engine entries, and
/// the engine holds as many log entries as the leader stamps ahead.
#[test]
fn scene_recalls_on_a_large_shape_apply_on_every_replica() {
    let domains: Vec<Domain> = (0..3).map(|_| Domain::new()).collect();
    let replicas: Vec<(Arc<Engine>, EngineAudio)> = domains
        .iter()
        .enumerate()
        .map(|(r, domain)| {
            let flow = |n: usize| format!("5fbec3b1-1b0b-417e-a9f4-a7b1f1fd{r:02x}{n:02x}");
            let v = serde_json::json!({
                "blockSize": B,
                "readerMarginSamples": 960,
                "libmxl": libmxl(),
                "domains": [{ "name": "d", "path": domain.0 }],
                "inputs": (0..ROWS / 8).map(|n| serde_json::json!({
                    "name": format!("in{n}"), "domain": "d", "flowId": flow(n),
                    "channels": 8 })).collect::<Vec<_>>(),
                "outputs": (0..2).map(|n| serde_json::json!({
                    "name": format!("out{n}"), "domain": "d", "flowId": flow(0x10 + n),
                    "label": "scene", "group": "samplez-test", "role": format!("Audio {n}"),
                    "channels": COLUMNS / 2 })).collect::<Vec<_>>(),
                "matrix": vec![vec![0.0; COLUMNS]; ROWS],
                "rt": { "rtCpu": "none" },
            });
            bridge_of(&v, 1 << 12)
        })
        .collect();
    let processed = |e: &Engine| e.progress().and_then(|p| p.processed);
    wait_for("every replica computes", || {
        replicas.iter().all(|(e, _)| processed(e).is_some())
    });
    let first = replicas
        .iter()
        .map(|(e, _)| processed(e).unwrap())
        .max()
        .unwrap();
    let recalls = 64u64;
    let at = |id: u64| (first + 500 + id) * B;
    for id in 1..=recalls {
        let entries = scene(id as f32 / recalls as f32);
        assert_eq!(entries.len(), 1616);
        for (_, audio) in &replicas {
            audio.appended(id, at(id), &entries);
        }
    }
    for (_, audio) in &replicas {
        audio.committed(recalls);
    }
    let end = at(recalls) / B + 480 / B + 2;
    wait_for("the last recall ramped", || {
        replicas.iter().all(|(e, _)| processed(e) > Some(end))
    });
    for (e, audio) in &replicas {
        assert_eq!(audio.sample().entries_refused, 0);
        let c = e.counters();
        assert_eq!(c.command_late.load(Ordering::Relaxed), 0);
        assert_eq!(c.strip_refused.load(Ordering::Relaxed), 0);
        let copy = loop {
            match e.copy_core(Duration::from_secs(2)) {
                Err(samplez::CopyError::Passed { .. }) => continue,
                c => break c.unwrap(),
            }
        };
        for input in 0..ROWS {
            for output in 0..COLUMNS {
                assert_eq!(
                    copy.core.gain(input, output),
                    scene_gain(1.0, input, output),
                    "{input} -> {output}"
                );
            }
        }
    }
}

const SOURCES: [&str; 4] = [
    "5fbec3b1-1b0b-417e-a9f4-a7b1f1fd3a00",
    "5fbec3b1-1b0b-417e-a9f4-a7b1f1fd3a01",
    "5fbec3b1-1b0b-417e-a9f4-a7b1f1fd3a02",
    "5fbec3b1-1b0b-417e-a9f4-a7b1f1fd3a03",
];

/// A recall re-routing both inputs to the other two sources.
fn recall() -> Vec<Entry> {
    (0..2)
        .map(|slot| Entry::Route {
            slot,
            flow_id: SOURCES[2 + slot].to_owned(),
        })
        .collect()
}

/// A recall changing the sources of two inputs of one domain applies on
/// every replica, one generation re-routing both, and no replica counts
/// a refused entry.
#[test]
fn a_two_source_recall_applies_on_every_replica() {
    let domains: Vec<Domain> = (0..3).map(|_| Domain::new()).collect();
    let replicas: Vec<(Arc<Engine>, EngineAudio)> = domains
        .iter()
        .map(|domain| {
            let v = serde_json::json!({
                "blockSize": B,
                "readerMarginSamples": 960,
                "libmxl": libmxl(),
                "domains": [{ "name": "d", "path": domain.0 }],
                "inputs": (0..2).map(|n| serde_json::json!({
                    "name": format!("in{n}"), "domain": "d", "flowId": SOURCES[n],
                    "channels": 1 })).collect::<Vec<_>>(),
                "outputs": [{ "name": "out0", "domain": "d",
                              "flowId": "8f2b8f6e-0d8a-4b8e-9d55-2f4c1f6f7f10",
                              "label": "recall", "group": "samplez-test", "role": "Audio 0",
                              "channels": 1 }],
                "matrix": [[1.0], [1.0]],
                "rt": { "rtCpu": "none" },
            });
            bridge_of(&v, 1 << 12)
        })
        .collect();
    let processed = |e: &Engine| e.progress().and_then(|p| p.processed);
    wait_for("every replica computes", || {
        replicas.iter().all(|(e, _)| processed(e).is_some())
    });
    let first = replicas
        .iter()
        .map(|(e, _)| processed(e).unwrap())
        .max()
        .unwrap();
    let at = (first + 300) * B;
    for (_, audio) in &replicas {
        audio.appended(1, at, &recall());
        audio.committed(1);
    }
    wait_for("both inputs re-routed", || {
        replicas.iter().all(|(e, _)| {
            let s = e.status();
            s.inputs[0].flow_id == SOURCES[2] && s.inputs[1].flow_id == SOURCES[3]
        })
    });
    for (e, audio) in &replicas {
        assert_eq!(audio.sample().entries_refused, 0);
        assert_eq!(e.counters().command_late.load(Ordering::Relaxed), 0);
    }
}

const ROUTED: &str = "5fbec3b1-1b0b-417e-a9f4-a7b1f1fd2b9e";

/// A command re-routing input 0 to [`ROUTED`] and trimming its strip.
fn route_and_trim() -> Vec<Entry> {
    vec![
        Entry::Route {
            slot: 0,
            flow_id: ROUTED.to_owned(),
        },
        Entry::Strip {
            slot: 0,
            param: StripParam::Trim { db: -6.0 },
        },
    ]
}

/// A replica rebuilt from product state, as after a snapshot install,
/// gets the flow a `Route` moved a slot to and the strip parameters the
/// log set: from the rebuild on its slot reads the new flow, its old one
/// gone, and its pages equal those of a replica that applied the entry.
#[test]
fn a_rebuilt_replica_reads_the_routed_flow_with_its_strip_parameters() {
    let mut seen = Vec::new();
    for _ in 0..3 {
        match rebuild_after_a_route() {
            Ok(()) => return,
            Err(why) => {
                eprintln!("run disturbed ({why}): running it again");
                seen.push(why);
            }
        }
    }
    panic!("every run was disturbed: {seen:?}");
}

fn rebuild_after_a_route() -> Result<(), String> {
    let domain = Domain::new();
    std::fs::write(
        domain.0.join("options.json"),
        r#"{"urn:x-mxl:option:history_duration/v1.0": 1000000000}"#,
    )
    .unwrap();
    let input = "5fbec3b1-1b0b-417e-a9f4-a7b1f1fd2b9d";
    let old = Pilot::start(&domain, input);
    let _routed = Pilot::start(&domain, ROUTED);
    let (donor, donor_audio) = bridge_on(
        &domain,
        1 << 12,
        [input, "8f2b8f6e-0d8a-4b8e-9d55-2f4c1f6f7f06"],
    );
    let (joiner, joiner_audio) = bridge_on(
        &domain,
        1 << 12,
        [input, "8f2b8f6e-0d8a-4b8e-9d55-2f4c1f6f7f07"],
    );
    let state = samplez::ProductState {
        limiters: Vec::new(),
        delays: Vec::new(),
        tones: Vec::new(),
        tone_ramps: Vec::new(),
        gains: vec![vec![1.0]],
        up: vec![true],
        flows: vec![Some(ROUTED.to_owned())],
        outputs: Vec::new(),
        pre_strip_meters: Vec::new(),
        loudness_running: Vec::new(),
        strips: vec![vec![StripParam::Trim { db: -6.0 }]],
        ducks: Vec::new(),
        masks: Vec::new(),
        in_flight: Default::default(),
        pending: Vec::new(),
        fading: Vec::new(),
        last_id: 1,
        ..Default::default()
    };
    let processed = |e: &Engine| e.progress().and_then(|p| p.processed).unwrap_or(0);
    wait_for("both read the input", || {
        [&donor, &joiner]
            .iter()
            .all(|e| e.status().inputs[0].state == InputState::Attached && processed(e) > 0)
    });
    let at = (processed(&donor) + 40) * B;
    donor_audio.appended(1, at, &route_and_trim());
    donor_audio.committed(1);
    // The joiner's state jumps past entry 1, as a snapshot install does.
    joiner_audio.drop_engine();
    wait_for("the index passed", || processed(&donor) > at / B + 10);
    wait_for("rebuilt", || joiner_audio.rebuild_engine(&state, 0));
    let rebuilt = processed(&joiner);
    drop(old);
    let silenced = |e: &Engine| e.counters().input_silenced_blocks.load(Ordering::Relaxed);
    let from = ((rebuilt + 1) * B + 2 * 480).div_ceil(PAGE) + 2;
    let end = (from + 6) * PAGE / B;
    let (mut pd, mut pj) = (BTreeMap::new(), BTreeMap::new());
    let keep = |pages: &mut BTreeMap<u64, Page>, audio: &EngineAudio| {
        for p in audio.sample().own.pages {
            pages.insert(p.page, p);
        }
    };
    let silenced_from = std::cell::Cell::new(None);
    let deadline = Instant::now() + Duration::from_secs(10);
    while [&donor, &joiner]
        .iter()
        .any(|e| processed(e) <= end + PAGE / B)
    {
        assert!(Instant::now() < deadline, "pages within 10 s");
        if silenced_from.get().is_none() && processed(&joiner) * B >= from * PAGE {
            silenced_from.set(Some(silenced(&joiner)));
        }
        keep(&mut pd, &donor_audio);
        keep(&mut pj, &joiner_audio);
        std::thread::sleep(Duration::from_millis(5));
    }
    keep(&mut pd, &donor_audio);
    keep(&mut pj, &joiner_audio);
    assert_eq!(
        silenced(&joiner),
        silenced_from.get().unwrap(),
        "the joiner read its old flow"
    );
    let mut compared = 0;
    for p in from..end * B / PAGE {
        let (Some(d), Some(j)) = (pd.get(&p), pj.get(&p)) else {
            continue;
        };
        assert_eq!(j.hash, d.hash, "page {p}");
        compared += 1;
    }
    if compared < 3 {
        return Err(format!("{compared} pages compared"));
    }
    assert_eq!(joiner.status().inputs[0].flow_id, ROUTED);
    Ok(())
}

/// Two input slots in two input domains, `a` and `b`, into one output of
/// domain `a`; no flow is written.
fn two_domains(d0: &Domain, d1: &Domain, output: &str) -> serde_json::Value {
    serde_json::json!({
        "blockSize": B,
        "readerMarginSamples": 960,
        "libmxl": libmxl(),
        "domains": [{ "name": "a", "path": d0.0 }, { "name": "b", "path": d1.0 }],
        "inputs": [
            { "name": "in0", "domain": "a", "flowId": "5fbec3b1-1b0b-417e-a9f4-a7b1f1fd5a00", "channels": 1 },
            { "name": "in1", "domain": "b", "flowId": "5fbec3b1-1b0b-417e-a9f4-a7b1f1fd5b00", "channels": 1 },
        ],
        "outputs": [{ "name": "out0", "domain": "a", "flowId": output,
                      "label": "domains", "group": "samplez-test", "role": "Audio 0", "channels": 1 }],
        "matrix": [[1.0], [1.0]],
        "rt": { "rtCpu": "none" },
    })
}

/// A re-route of both slots, of two domains, as a command flagged `None`
/// derives during a rollout: a live engine keeps the lower slot's route
/// and leaves the other out. A replica rebuilt from the product state,
/// which holds both, reads what the live one reads, and a gain the
/// engine refuses is silenced in the rebuild rather than refusing it.
#[test]
fn a_rebuilt_replica_reads_what_a_cross_domain_reroute_left_live() {
    let (d0, d1) = (Domain::new(), Domain::new());
    let (live, live_audio) = bridge_of(
        &two_domains(&d0, &d1, "8f2b8f6e-0d8a-4b8e-9d55-2f4c1f6f7f30"),
        1 << 12,
    );
    let (rebuilt, rebuilt_audio) = bridge_of(
        &two_domains(&d0, &d1, "8f2b8f6e-0d8a-4b8e-9d55-2f4c1f6f7f31"),
        1 << 12,
    );
    let processed = |e: &Engine| e.progress().and_then(|p| p.processed);
    wait_for("both compute", || {
        processed(&live).is_some() && processed(&rebuilt).is_some()
    });
    let routed = [
        "5fbec3b1-1b0b-417e-a9f4-a7b1f1fd5a01",
        "5fbec3b1-1b0b-417e-a9f4-a7b1f1fd5b01",
    ];
    let reroute: Vec<Entry> = (0..2)
        .map(|slot| Entry::Route {
            slot,
            flow_id: routed[slot].to_owned(),
        })
        .collect();
    let at = (processed(&live).unwrap() + 100) * B;
    live_audio.appended(1, at, &reroute);
    live_audio.committed(1);
    let flows =
        |e: &Engine| -> Vec<String> { e.status().inputs.into_iter().map(|i| i.flow_id).collect() };
    wait_for("slot 0 re-routed", || flows(&live)[0] == routed[0]);
    assert_eq!(live_audio.sample().entries_filtered, 1);
    let mut state = samplez::ProductState {
        limiters: Vec::new(),
        delays: Vec::new(),
        tones: Vec::new(),
        tone_ramps: Vec::new(),
        gains: vec![vec![1.0], vec![1.0]],
        up: vec![true, true],
        flows: routed.map(|f| Some(f.to_owned())).to_vec(),
        outputs: Vec::new(),
        pre_strip_meters: Vec::new(),
        loudness_running: Vec::new(),
        strips: vec![Vec::new(), Vec::new()],
        ducks: Vec::new(),
        masks: Vec::new(),
        in_flight: Default::default(),
        pending: Vec::new(),
        fading: Vec::new(),
        last_id: 1,
        ..Default::default()
    };
    rebuilt_audio.drop_engine();
    assert!(rebuilt_audio.rebuild_engine(&state, 0), "rebuilt");
    assert_eq!(
        flows(&rebuilt),
        flows(&live),
        "the flows the live one reads"
    );
    // A live replica keeps the previous gain of a cell it refuses; the
    // product state holds no previous one, so the rebuild silences it.
    state.gains[1][0] = f32::INFINITY;
    state.last_id = 2;
    assert!(rebuilt_audio.rebuild_engine(&state, 0), "rebuilt again");
    // Past the gains' fade-in.
    std::thread::sleep(Duration::from_millis(100));
    let core = loop {
        match rebuilt.copy_core(Duration::from_secs(2)) {
            Err(samplez::CopyError::Passed { .. }) => continue,
            c => break c.unwrap(),
        }
    };
    assert_eq!((core.core.gain(0, 0), core.core.gain(1, 0)), (1.0, 0.0));
    // A duck setting or mask the engine refuses is left at what no entry
    // sets, the others taken: nine keys, and a mask on a column the
    // configuration names no duck column.
    state.ducks = vec![samplez::DuckTargets {
        keys: vec![(0, 1.0); 9],
        mode: samplez_dsp::DuckMode::On,
        depths: vec![12.0],
        ..samplez::DuckTargets::default()
    }];
    state.masks = vec![vec![1], vec![0]];
    state.last_id = 3;
    assert!(
        rebuilt_audio.rebuild_engine(&state, 0),
        "rebuilt with ducks"
    );
    let core = loop {
        match rebuilt.copy_core(Duration::from_secs(2)) {
            Err(samplez::CopyError::Passed { .. }) => continue,
            c => break c.unwrap(),
        }
    };
    let d = core.core.detector(0).unwrap();
    assert_eq!((d.key(0), d.mode()), (None, samplez_dsp::DuckMode::On));
    assert_eq!(core.core.duck_depth(0, 0), 12.0);
    assert_eq!(core.core.duck_mask(0, 0), 0);
}

/// A rebuild offered for a floor further ahead than the rebuild's own
/// wait, as continuous writes keep it with a `maxApplyLead` near 100 ms
/// and a generation's build ahead of that, waits for the floor and
/// installs: refused, the replica would never rebuild under writes.
#[test]
fn a_rebuild_waits_for_a_floor_the_lead_and_a_build_ahead() {
    let domain = Domain::new();
    let v = serde_json::json!({
        "blockSize": B,
        "readerMarginSamples": 960,
        "libmxl": libmxl(),
        "domains": [{ "name": "d", "path": domain.0 }],
        "inputs": [{ "name": "in0", "domain": "d",
                     "flowId": "5fbec3b1-1b0b-417e-a9f4-a7b1f1fd2b8a", "channels": 1 }],
        "outputs": [{ "name": "out0", "domain": "d", "flowId": "8f2b8f6e-0d8a-4b8e-9d55-2f4c1f6f7f32",
                      "label": "bridge", "group": "samplez-test", "role": "Audio 0", "channels": 1 }],
        "matrix": [[1.0]],
        "rt": { "rtCpu": "none" },
    });
    let timing = Timing {
        margin: 960,
        max_apply_lead: Duration::from_millis(100),
        ..Timing::defaults(B)
    };
    let (engine, audio) = bridge_timed(&v, 1 << 12, &timing);
    wait_for("a block computed", || {
        engine.progress().unwrap().processed.is_some()
    });
    let state = samplez::ProductState {
        limiters: Vec::new(),
        delays: Vec::new(),
        tones: Vec::new(),
        tone_ramps: Vec::new(),
        gains: vec![vec![0.5]],
        up: vec![true],
        flows: vec![Some("5fbec3b1-1b0b-417e-a9f4-a7b1f1fd2b8a".to_owned())],
        outputs: Vec::new(),
        pre_strip_meters: Vec::new(),
        loudness_running: Vec::new(),
        strips: vec![Vec::new()],
        ducks: Vec::new(),
        masks: Vec::new(),
        in_flight: Default::default(),
        pending: Vec::new(),
        fading: Vec::new(),
        last_id: 1,
        ..Default::default()
    };
    // Past the 100 ms a rebuild waits beyond the lead, and as far ahead as
    // the lead of a set whose commits are slow.
    for ms in [180, 900] {
        audio.drop_engine();
        let now = (engine.progress().unwrap().processed.unwrap() + 1) * B;
        let floor = (now + ms * 48).next_multiple_of(B);
        assert!(audio.rebuild_engine(&state, floor), "rebuilt {ms} ms ahead");
        let installed = engine.progress().unwrap().processed.unwrap();
        assert!(installed * B + B >= floor, "installed at {installed}");
    }
}

/// Two mono input slots reading one flow into one output, as a product
/// drives them: `fader <slot> <gain>`, `vca <gain>`, `gate <slot> <dB>`
/// for the gate threshold, `recall <gain>` setting both faders, `duck
/// <dB>` holding duck group 0 down on slot 0 by that depth, `mask <0|1>`
/// the duck mask of slot 0's term, 1 unless set.
#[derive(serde::Serialize, serde::Deserialize)]
struct Console {
    faders: [f32; 2],
    vca: f32,
    gates: [f32; 2],
    flow: String,
    #[serde(default)]
    duck: Option<f32>,
    #[serde(default)]
    unmasked: bool,
}

impl Console {
    fn new(flow: &str) -> Console {
        Console {
            faders: [1.0, 1.0],
            vca: 1.0,
            gates: [-60.0, -60.0],
            flow: flow.to_owned(),
            duck: None,
            unmasked: false,
        }
    }
}

impl Product for Console {
    const DERIVATION_VERSION: u32 = 1;
    type Change = ();
    const DRIVES_ENGINE: bool = true;

    fn apply(&mut self, _: &Origin, command: &[u8], _: &Apply) -> Effect<()> {
        let text = std::str::from_utf8(command).expect("utf-8");
        let number = |s: &str| s.parse::<f32>().unwrap();
        match text.split(' ').collect::<Vec<_>>()[..] {
            ["fader", slot, gain] => self.faders[slot.parse::<usize>().unwrap()] = number(gain),
            ["vca", gain] => self.vca = number(gain),
            ["gate", slot, db] => self.gates[slot.parse::<usize>().unwrap()] = number(db),
            ["recall", gain] => self.faders = [number(gain), number(gain) / 2.0],
            ["duck", db] => self.duck = Some(number(db)),
            ["mask", mask] => self.unmasked = mask == "0",
            _ => return Effect::Stale,
        }
        Effect::Changed(())
    }
    fn expire(&mut self, _: &SessionKey) -> Effect<()> {
        Effect::Unchanged
    }
    fn forget(&mut self, _: &SessionKey) {}
    fn delta(&self, _: u64, _: &[Changed<'_, ()>]) -> String {
        String::new()
    }
    fn text(&self) -> String {
        String::new()
    }
    fn save(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("encodes")
    }
    fn load(&mut self, saved: &[u8]) -> Result<(), String> {
        *self = serde_json::from_slice(saved).map_err(|e| e.to_string())?;
        Ok(())
    }
    fn config_hash(&self) -> u64 {
        0
    }
    fn targets(&self) -> Option<Targets> {
        let gate = |slot: usize| {
            vec![StripParam::Gate(GateParams {
                enabled: true,
                threshold_db: self.gates[slot],
                range_db: 30.0,
                attack_ms: 1.0,
                release_ms: 200.0,
            })]
        };
        let (ducks, masks) = match self.duck {
            Some(db) => (
                vec![DuckTargets {
                    held: true,
                    depths: vec![db, 0.0],
                    ..DuckTargets::default()
                }],
                vec![vec![u8::from(!self.unmasked)], vec![0]],
            ),
            None => (Vec::new(), Vec::new()),
        };
        Some(Targets {
            gains: (0..2).map(|s| vec![self.faders[s] * self.vca]).collect(),
            flows: vec![Some(self.flow.clone()); 2],
            strips: (0..2).map(gate).collect(),
            ducks,
            masks,
            ..Targets::default()
        })
    }
}

/// An engine of [`Console`]'s shape reading `input`, writing `output`,
/// its output column ducked when `ducked`.
fn console_with(
    domain: &Domain,
    input: &str,
    output: &str,
    ducked: bool,
) -> (Arc<Engine>, EngineAudio) {
    let v = serde_json::json!({
        "blockSize": B,
        "readerMarginSamples": 960,
        "libmxl": libmxl(),
        "domains": [{ "name": "d", "path": domain.0 }],
        "inputs": (0..2).map(|n| serde_json::json!({
            "name": format!("in{n}"), "domain": "d", "flowId": input, "channels": 1 }))
            .collect::<Vec<_>>(),
        "outputs": [{ "name": "out0", "domain": "d", "flowId": output, "label": "console",
                      "group": "samplez-test", "role": "Audio 0", "channels": 1 }],
        "matrix": [[1.0], [1.0]],
        "duckColumns": if ducked { vec![0] } else { Vec::new() },
        "rt": { "rtCpu": "none" },
    });
    bridge_of(&v, 1 << 12)
}

/// A machine applying a log of [`Console`] commands, one per entry.
struct Machine(StateMachine<Console>);

impl Machine {
    fn new(flow: &str) -> Machine {
        Machine(StateMachine::new(
            Console::new(flow),
            Limits::defaults(48_000),
        ))
    }

    /// Applies entry `index`, command `body` stamped `stamp` asking for
    /// `at`: the record it derived.
    fn apply(&mut self, index: u64, stamp: u64, at: u64, body: &str) -> Arc<Record> {
        let command = Command {
            origin: Origin {
                principal: "anonymous".into(),
                session: "s".into(),
                role: samplez_service::Role::Operator,
                connection: "r0:n:1".into(),
            },
            id: index.to_string(),
            at_index: Some(at),
            body: body.as_bytes().to_vec(),
            generation: None,
        };
        let request = Request {
            stamp,
            body: Body::Commands(vec![command]),
        };
        self.0.apply_at(index, 1, &request);
        Arc::clone(&self.0.records[&index])
    }
}

/// Collects the page records of every engine of `audios` until each has
/// processed block `end`: per engine, by page.
fn pages_until(
    engines: &[(&Engine, &EngineAudio)],
    end: u64,
) -> Result<Vec<BTreeMap<u64, Page>>, String> {
    let mut pages = vec![BTreeMap::new(); engines.len()];
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        for (n, (_, audio)) in engines.iter().enumerate() {
            for p in audio.sample().own.pages {
                pages[n].insert(p.page, p);
            }
        }
        let done = (engines.iter())
            .all(|(e, _)| e.progress().and_then(|p| p.processed).unwrap_or(0) > end);
        if done {
            return Ok(pages);
        }
        if Instant::now() > deadline {
            return Err("pages within 10 s".into());
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Pages `from..=to` of `a` and `b` equal by hash and fingerprint: the
/// number compared.
fn equal_pages(
    a: &BTreeMap<u64, Page>,
    b: &BTreeMap<u64, Page>,
    from: u64,
    to: u64,
) -> Result<usize, String> {
    let mut compared = 0;
    for p in from..=to {
        let (Some(x), Some(y)) = (a.get(&p), b.get(&p)) else {
            continue;
        };
        if (x.hash, x.fingerprint) != (y.hash, y.fingerprint) {
            return Err(format!("page {p} differs"));
        }
        compared += 1;
    }
    Ok(compared)
}

const CONSOLE_INPUT: &str = "5fbec3b1-1b0b-417e-a9f4-a7b1f1fd6a00";

/// A domain with a second of history and a pilot on [`CONSOLE_INPUT`],
/// and two console engines reading it, past their fade-in from the
/// attach.
fn consoles(domain: &Domain) -> [(Arc<Engine>, EngineAudio); 2] {
    consoles_with(domain, false)
}

/// [`consoles`], their output column ducked when `ducked`.
fn consoles_with(domain: &Domain, ducked: bool) -> [(Arc<Engine>, EngineAudio); 2] {
    std::fs::write(
        domain.0.join("options.json"),
        r#"{"urn:x-mxl:option:history_duration/v1.0": 1000000000}"#,
    )
    .unwrap();
    let engines = [
        console_with(
            domain,
            CONSOLE_INPUT,
            "8f2b8f6e-0d8a-4b8e-9d55-2f4c1f6f7f40",
            ducked,
        ),
        console_with(
            domain,
            CONSOLE_INPUT,
            "8f2b8f6e-0d8a-4b8e-9d55-2f4c1f6f7f41",
            ducked,
        ),
    ];
    wait_for("both read the input", || {
        engines.iter().all(|(e, _)| {
            e.status()
                .inputs
                .iter()
                .all(|i| i.state == InputState::Attached)
                && e.progress().and_then(|p| p.processed).is_some()
        })
    });
    std::thread::sleep(Duration::from_millis(200));
    engines
}

fn processed_of(e: &Engine) -> u64 {
    e.progress().and_then(|p| p.processed).unwrap_or(0)
}

/// Two engines each handed the records its own machine derived from one
/// log (design test 22): a VCA move, a gate change and a recall derive
/// equal records on both machines, and the engines compute equal pages
/// from the first entry's index on.
#[test]
fn two_engines_fed_two_machines_records_compute_equal_pages() {
    undisturbed(machines_records_on_two_engines);
}

fn machines_records_on_two_engines() -> Result<(), String> {
    let domain = Domain::new();
    let _pilot = Pilot::start(&domain, CONSOLE_INPUT);
    let [(ea, aa), (eb, ab)] = consoles(&domain);
    let silenced = |e: &Engine| e.counters().input_silenced_blocks.load(Ordering::Relaxed);
    let silenced_before = silenced(&ea) + silenced(&eb);
    let (mut ma, mut mb) = (Machine::new(CONSOLE_INPUT), Machine::new(CONSOLE_INPUT));
    let log = ["vca 0.5", "gate 0 -20", "recall 0.8", "fader 1 0.25"];
    let (mut first, mut last) = (None, 0);
    for (n, body) in log.iter().enumerate() {
        let index = n as u64 + 1;
        let stamp = processed_of(&ea).max(processed_of(&eb)) * B;
        let at = stamp + 40 * B;
        let (ra, rb) = (
            ma.apply(index, stamp, at, body),
            mb.apply(index, stamp, at, body),
        );
        assert_eq!(ra, rb, "entry {index}: equal records");
        aa.appended(index, ra.at_index, &ra.entries);
        aa.committed(index);
        ab.appended(index, rb.at_index, &rb.entries);
        ab.committed(index);
        first.get_or_insert(ra.at_index);
        last = ra.at_index;
        std::thread::sleep(Duration::from_millis(10));
    }
    let end = (last + 480) / B + 4 * PAGE / B;
    let pages = pages_until(&[(&ea, &aa), (&eb, &ab)], end + PAGE / B)?;
    if silenced(&ea) + silenced(&eb) > silenced_before {
        return Err("an input block silenced".into());
    }
    let from = first.unwrap() / PAGE;
    let compared = equal_pages(&pages[0], &pages[1], from, end * B / PAGE)?;
    if compared < 4 {
        return Err(format!("{compared} pages compared"));
    }
    for e in [&ea, &eb] {
        assert_eq!(e.counters().command_late.load(Ordering::Relaxed), 0);
    }
    Ok(())
}

/// How a rebuild meets the floor (design test 25).
#[derive(Clone, Copy, Debug)]
enum Floor {
    /// An entry after the state read takes effect at exactly its floor.
    At,
    /// An entry after the state read passes before the install: the
    /// install is missed, and a fresh read installs.
    Passed,
    /// Nothing written for a while: the floor lies in the past.
    Idle,
}

/// A core rebuilt from a machine's product state at its floor, with the
/// records after it handed on top while fader writes go on, computes the
/// live engine's pages once the ramps of the install and of the last
/// write ended.
#[test]
fn a_core_rebuilt_at_the_floor_computes_the_live_pages() {
    for case in [Floor::At, Floor::Passed, Floor::Idle] {
        undisturbed(|| rebuild_at_the_floor(case));
    }
}

fn rebuild_at_the_floor(case: Floor) -> Result<(), String> {
    let domain = Domain::new();
    let _pilot = Pilot::start(&domain, CONSOLE_INPUT);
    let [(live, la), (rebuilt, ra)] = consoles(&domain);
    let silenced = |e: &Engine| e.counters().input_silenced_blocks.load(Ordering::Relaxed);
    let silenced_before = silenced(&live) + silenced(&rebuilt);
    let mut m = Machine::new(CONSOLE_INPUT);
    let index = std::cell::Cell::new(0u64);
    // Entry `body` asking for `ahead` blocks past the latest block either
    // engine computed, handed to both as contact hands it.
    let write = |m: &mut Machine, body: &str, ahead: u64| {
        index.set(index.get() + 1);
        let index = index.get();
        let stamp = processed_of(&live).max(processed_of(&rebuilt)) * B;
        let r = m.apply(index, stamp, stamp + ahead * B, body);
        for audio in [&la, &ra] {
            audio.appended(index, r.at_index, &r.entries);
            audio.committed(index);
        }
        (index, r)
    };
    for n in 0..3 {
        write(&mut m, &format!("fader 0 0.{}", n + 3), 40);
    }
    ra.drop_engine();
    match case {
        Floor::At => {
            write(&mut m, "fader 1 0.7", 40);
            let (n, floor) = (index.get(), m.0.floor);
            let state = m.0.product_state(n);
            let (_, r) = write(&mut m, "fader 0 0.2", 5);
            assert_eq!(r.at_index, floor, "at exactly the floor");
            if !ra.rebuild_engine(&state, floor) {
                return Err("not rebuilt".into());
            }
        }
        Floor::Passed => {
            write(&mut m, "fader 1 0.7", 40);
            let (n, floor) = (index.get(), m.0.floor);
            let stale = m.0.product_state(n);
            write(&mut m, "fader 0 0.2", 5);
            wait_for("its index passed", || {
                processed_of(&rebuilt) > m.0.floor / B + 2
            });
            assert!(
                !ra.rebuild_engine(&stale, floor),
                "an entry it lacks passed"
            );
            let fresh = m.0.product_state(index.get());
            if !ra.rebuild_engine(&fresh, m.0.floor) {
                return Err("not rebuilt from a fresh read".into());
            }
        }
        Floor::Idle => {
            wait_for("the floor passed", || {
                processed_of(&rebuilt) > m.0.floor / B + 20
            });
            let state = m.0.product_state(index.get());
            if !ra.rebuild_engine(&state, m.0.floor) {
                return Err("not rebuilt".into());
            }
        }
    }
    let installed = processed_of(&rebuilt);
    let mut last = 0;
    for n in 0..10 {
        let (_, r) = write(&mut m, &format!("fader {} 0.{}", n % 2, n + 1), 40);
        last = r.at_index;
        std::thread::sleep(Duration::from_millis(5));
    }
    let from = ((installed + 1) * B + 2 * 480).div_ceil(PAGE) + 2;
    let end = (last + 480) / B + 4 * PAGE / B;
    let pages = pages_until(&[(&live, &la), (&rebuilt, &ra)], end + PAGE / B)?;
    if silenced(&live) + silenced(&rebuilt) > silenced_before {
        return Err("an input block silenced".into());
    }
    let compared = equal_pages(&pages[0], &pages[1], from, end * B / PAGE)?;
    if compared < 4 {
        return Err(format!("{case:?}: {compared} pages compared"));
    }
    assert_eq!(rebuilt.counters().command_late.load(Ordering::Relaxed), 0);
    Ok(())
}

/// A command giving a gain the engine refuses, NaN, an infinity or one
/// past `MAX_GAIN`, leaves a live engine handed the records and one rebuilt
/// from the product state past it computing the same pages: both silence
/// the cell, where the live one would hold its previous gain and the
/// rebuilt one, from a state holding no previous gain, silence it.
#[test]
fn a_refused_gain_leaves_a_live_and_a_rebuilt_engine_alike() {
    for gain in ["NaN", "inf", "2e6"] {
        undisturbed(|| refused_gain_live_and_rebuilt(gain));
    }
}

fn refused_gain_live_and_rebuilt(gain: &str) -> Result<(), String> {
    let domain = Domain::new();
    let _pilot = Pilot::start(&domain, CONSOLE_INPUT);
    let [(live, la), (rebuilt, ra)] = consoles(&domain);
    let silenced = |e: &Engine| e.counters().input_silenced_blocks.load(Ordering::Relaxed);
    let silenced_before = silenced(&live) + silenced(&rebuilt);
    let mut m = Machine::new(CONSOLE_INPUT);
    let index = std::cell::Cell::new(0u64);
    let write = |m: &mut Machine, body: &str| {
        index.set(index.get() + 1);
        let index = index.get();
        let stamp = processed_of(&live).max(processed_of(&rebuilt)) * B;
        let r = m.apply(index, stamp, stamp + 40 * B, body);
        for audio in [&la, &ra] {
            audio.appended(index, r.at_index, &r.entries);
            audio.committed(index);
        }
        r
    };
    write(&mut m, "fader 0 0.5");
    ra.drop_engine();
    write(&mut m, &format!("fader 0 {gain}"));
    wait_for("the floor passed", || {
        processed_of(&rebuilt) > m.0.floor / B + 20
    });
    let state = m.0.product_state(index.get());
    if !ra.rebuild_engine(&state, m.0.floor) {
        return Err("not rebuilt".into());
    }
    let installed = processed_of(&rebuilt);
    let mut last = 0;
    for n in 0..4 {
        last = write(&mut m, &format!("fader 1 0.{}", n + 2)).at_index;
        std::thread::sleep(Duration::from_millis(5));
    }
    let from = ((installed + 1) * B + 2 * 480).div_ceil(PAGE) + 2;
    let end = (last + 480) / B + 4 * PAGE / B;
    let pages = pages_until(&[(&live, &la), (&rebuilt, &ra)], end + PAGE / B)?;
    if silenced(&live) + silenced(&rebuilt) > silenced_before {
        return Err("an input block silenced".into());
    }
    let compared = equal_pages(&pages[0], &pages[1], from, end * B / PAGE)
        .map_err(|e| format!("{gain}: {e}: the live engine holds another gain"))?;
    if compared < 4 {
        return Err(format!("{gain}: {compared} pages compared"));
    }
    Ok(())
}

/// A gate threshold the engine refuses as NaN and a duck depth past
/// `DEPTH_DB` leave a live engine handed the records and one rebuilt
/// from the product state past them computing the same pages: both take
/// the gate off, its neutral form, and the depth at 40 dB, the end of
/// its range, where the live one would hold its previous gate and depth
/// and the rebuilt one, holding no previous value, the strip's and the
/// group's defaults.
#[test]
fn a_refused_strip_and_duck_setting_leave_a_live_and_a_rebuilt_engine_alike() {
    undisturbed(refused_settings_live_and_rebuilt);
}

fn refused_settings_live_and_rebuilt() -> Result<(), String> {
    let domain = Domain::new();
    let _pilot = Pilot::start(&domain, CONSOLE_INPUT);
    let [(live, la), (rebuilt, ra)] = consoles_with(&domain, true);
    let silenced = |e: &Engine| e.counters().input_silenced_blocks.load(Ordering::Relaxed);
    let silenced_before = silenced(&live) + silenced(&rebuilt);
    let mut m = Machine::new(CONSOLE_INPUT);
    let index = std::cell::Cell::new(0u64);
    let write = |m: &mut Machine, body: &str| {
        index.set(index.get() + 1);
        let index = index.get();
        let stamp = processed_of(&live).max(processed_of(&rebuilt)) * B;
        let r = m.apply(index, stamp, stamp + 40 * B, body);
        for audio in [&la, &ra] {
            audio.appended(index, r.at_index, &r.entries);
            audio.committed(index);
        }
        r
    };
    // A closed gate and a held duck, both audible on the pilot.
    write(&mut m, "fader 0 0.5");
    write(&mut m, "gate 0 0");
    write(&mut m, "duck 12");
    ra.drop_engine();
    write(&mut m, "gate 0 NaN");
    write(&mut m, "duck 99");
    wait_for("the floor passed", || {
        processed_of(&rebuilt) > m.0.floor / B + 20
    });
    let state = m.0.product_state(index.get());
    if !ra.rebuild_engine(&state, m.0.floor) {
        return Err("not rebuilt".into());
    }
    let installed = processed_of(&rebuilt);
    let mut last = 0;
    for n in 0..4 {
        last = write(&mut m, &format!("fader 1 0.{}", n + 2)).at_index;
        std::thread::sleep(Duration::from_millis(5));
    }
    let from = ((installed + 1) * B + 2 * 480).div_ceil(PAGE) + 2;
    let end = (last + 480) / B + 4 * PAGE / B;
    let pages = pages_until(&[(&live, &la), (&rebuilt, &ra)], end + PAGE / B)?;
    if silenced(&live) + silenced(&rebuilt) > silenced_before {
        return Err("an input block silenced".into());
    }
    let compared = equal_pages(&pages[0], &pages[1], from, end * B / PAGE)
        .map_err(|e| format!("{e}: the live engine holds another gate or depth"))?;
    if compared < 4 {
        return Err(format!("{compared} pages compared"));
    }
    Ok(())
}

/// A replica rebuilt from its machine's product state, through a JSON
/// snapshot and the bridge's filter, inside a mask crossfade and a change
/// back over a depth changed twice within them, the second change while
/// the first one's ramp ran, computes the live engine's pages from its
/// install on: the tracker names every depth change the crossfade reads.
#[test]
fn a_replica_rebuilt_inside_a_mask_crossfade_over_two_depth_ramps_computes_the_live_pages() {
    undisturbed(mask_crossfade_over_two_depth_ramps_rebuilt);
}

fn mask_crossfade_over_two_depth_ramps_rebuilt() -> Result<(), String> {
    let domain = Domain::new();
    let _pilot = Pilot::start(&domain, CONSOLE_INPUT);
    let [(live, la), (rebuilt, ra)] = consoles_with(&domain, true);
    let silenced = |e: &Engine| e.counters().input_silenced_blocks.load(Ordering::Relaxed);
    let silenced_before = silenced(&live) + silenced(&rebuilt);
    let mut m = Machine::new(CONSOLE_INPUT);
    let index = std::cell::Cell::new(0u64);
    let write = |m: &mut Machine, body: &str, at: Option<u64>| {
        index.set(index.get() + 1);
        let index = index.get();
        let stamp = processed_of(&live).max(processed_of(&rebuilt)) * B;
        let r = m.apply(index, stamp, at.unwrap_or(stamp + 40 * B), body);
        for audio in [&la, &ra] {
            audio.appended(index, r.at_index, &r.entries);
            audio.committed(index);
        }
        r.at_index
    };
    // A held duck of 10 dB on slot 0, its term unmasked: a mask set
    // before the duck derives no entry.
    write(&mut m, "duck 10", None);
    write(&mut m, "mask 0", None);
    wait_for("the duck held", || {
        processed_of(&live) * B > m.0.floor + 4800
    });
    ra.drop_engine();
    // The install at a page start that is a block start, as the product
    // engine test has it: the mask on 240 samples before, the depth to 20
    // dB, the mask off and the depth to 30 dB each a block later.
    let unit = 64 * B;
    assert_eq!(unit % PAGE, 0);
    let now = processed_of(&live).max(processed_of(&rebuilt)) * B;
    // Within the rebuild's wait: REBUILD_WAIT and the apply lead.
    let install = (now + 2400).div_ceil(unit) * unit;
    for (n, body) in ["mask 1", "duck 20", "mask 0", "duck 30"]
        .iter()
        .enumerate()
    {
        let at = install - 240 + n as u64 * B;
        if write(&mut m, body, Some(at)) != at {
            return Err(format!("{body} not at {at}"));
        }
    }
    // The snapshot a restarted replica installs, as JSON.
    let bytes = serde_json::to_vec(&m.0.save()).map_err(|e| e.to_string())?;
    let mut loaded = Machine::new(CONSOLE_INPUT);
    let saved = serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
    loaded.0.load(saved, Limits::defaults(48_000))?;
    let state = loaded.0.product_state(index.get());
    assert_eq!(
        state.in_flight.depth_changes.len(),
        1,
        "{:?}",
        state.in_flight
    );
    if processed_of(&rebuilt) * B + 2 * B >= install {
        return Err("the install index passed before the rebuild".into());
    }
    if !ra.rebuild_engine(&state, install) {
        return Err("not rebuilt".into());
    }
    let first = install / PAGE;
    let pages = pages_until(&[(&live, &la), (&rebuilt, &ra)], (install + 4 * PAGE) / B)?;
    if silenced(&live) + silenced(&rebuilt) > silenced_before {
        return Err("an input block silenced".into());
    }
    if !pages.iter().all(|p| p.contains_key(&first)) {
        return Err(format!(
            "page {first} of the install not computed whole by both"
        ));
    }
    let compared = equal_pages(&pages[0], &pages[1], first, first + 2)
        .map_err(|e| format!("{e}: the rebuilt duck holds other gains"))?;
    assert_eq!(compared, 3);
    Ok(())
}

/// A sample names each output's enabled state as the log left it:
/// contact counts only enabled outputs when it finds the replica writing
/// nothing.
#[test]
fn a_sample_names_the_outputs_the_log_disabled() {
    let domain = Domain::new();
    let (engine, audio) = bridge(&domain, 1 << 16);
    assert_eq!(audio.sample().enabled, [true]);
    wait_for("a block computed", || {
        engine.progress().unwrap().processed.is_some()
    });
    let at = (engine.progress().unwrap().processed.unwrap() + 100) * B;
    audio.appended(
        1,
        at,
        &[Entry::Output {
            slot: 0,
            enabled: false,
        }],
    );
    audio.committed(1);
    wait_for("output 0 disabled", || audio.sample().enabled == [false]);
}

/// The flows whose lookup [`slow_open`] makes wait, and how long, once.
static SLOW_OPEN: Mutex<Vec<(String, Duration)>> = Mutex::new(Vec::new());

/// A lookup that waits the first time it looks up a flow [`SLOW_OPEN`]
/// names: a reader whose open takes that long.
fn slow_open(dir: &std::path::Path) -> bool {
    let name = dir.file_name().and_then(|n| n.to_str()).unwrap_or_default();
    let wait = {
        let mut slow = SLOW_OPEN.lock().unwrap();
        let n = slow
            .iter()
            .position(|(id, _)| name.starts_with(id.as_str()));
        n.map(|n| slow.remove(n).1)
    };
    if let Some(wait) = wait {
        std::thread::sleep(wait);
    }
    samplez_mxl::lookup::exists(dir)
}

/// A re-route whose reader opens past the entry's index on one replica
/// of three: that replica swaps its generation in on time without the
/// reader, reads the slot silent and reports it degraded and the input
/// unreadable, while the two others read it, so the input stays up; the
/// page verdicts leave its degraded pages out and diverge it on any other
/// that differs, never the others, with no disagreement. Once its reader
/// is open it reads the input again through the next build, and from the
/// first page after that block and the fade-in its pages are the others'
/// again.
#[test]
fn a_reader_open_late_on_one_replica_leaves_its_pages_to_the_verdicts() {
    let domain = Domain::new();
    std::fs::write(
        domain.0.join("options.json"),
        r#"{"urn:x-mxl:option:history_duration/v1.0": 1000000000}"#,
    )
    .unwrap();
    let next = "5fbec3b1-1b0b-417e-a9f4-a7b1f1fd6a11";
    let _src = Pilot::start(&domain, CONSOLE_INPUT);
    let _next = Pilot::start(&domain, next);
    let replica = |n: u32, slow: bool| {
        let v = serde_json::json!({
            "blockSize": B,
            "readerMarginSamples": 960,
            "rampSamples": 480,
            "libmxl": libmxl(),
            "domains": [{ "name": "d", "path": domain.0 }],
            "inputs": [{ "name": "in0", "domain": "d", "flowId": CONSOLE_INPUT, "channels": 1 }],
            "outputs": [{ "name": "out0", "domain": "d",
                          "flowId": format!("8f2b8f6e-0d8a-4b8e-9d55-2f4c1f6f7f5{n}"),
                          "label": "late open", "group": "samplez-test", "role": "Audio 0",
                          "channels": 1 }],
            "matrix": [[1.0]],
            "rt": { "rtCpu": "none" },
        });
        let mut config = Config::parse(&v.to_string()).unwrap();
        if slow {
            config.look = slow_open;
        }
        let timing = Timing {
            margin: 960,
            ..Timing::defaults(B)
        };
        bridge_config(config, 1 << 12, &timing)
    };
    let replicas = [replica(0, false), replica(1, false), replica(2, true)];
    // Committing, so that every block gets a status word with its digest.
    for (e, _) in &replicas {
        e.set_fence(u64::MAX).unwrap();
        start_committing(e);
    }
    let reads = |e: &Engine, state: InputState| e.status().inputs[0].state == state;
    wait_for("every replica reads its input", || {
        (replicas.iter()).all(|(e, _)| {
            reads(e, InputState::Attached) && e.progress().and_then(|p| p.processed).is_some()
        })
    });
    std::thread::sleep(Duration::from_millis(200));
    let mut pages = vec![BTreeMap::new(); 3];
    let collect = |pages: &mut [BTreeMap<u64, Page>]| {
        for (n, (_, audio)) in replicas.iter().enumerate() {
            for p in audio.sample().own.pages {
                pages[n].insert(p.page, p);
            }
        }
    };

    collect(&mut pages);
    SLOW_OPEN
        .lock()
        .unwrap()
        .push((next.to_owned(), Duration::from_millis(300)));
    let processed = |e: &Engine| e.progress().and_then(|p| p.processed).unwrap_or(0);
    let at = (replicas.iter().map(|(e, _)| processed(e)).max().unwrap() + 40) * B;
    let route = [Entry::Route {
        slot: 0,
        flow_id: next.to_owned(),
    }];
    for (_, audio) in &replicas {
        audio.appended(1, at, &route);
        audio.committed(1);
    }
    let (c, audio_c) = &replicas[2];
    let deadline = Instant::now() + Duration::from_secs(10);
    // The slow replica's votes while its reader is out, and the block it
    // read the input again at the latest.
    let (mut voted_down, mut others_up) = (false, true);
    let rejoined = loop {
        collect(&mut pages);
        let own = audio_c.sample().own;
        voted_down |= own.unreadable & 1 != 0 && own.readable & 1 == 0;
        for (_, audio) in &replicas[..2] {
            others_up &= audio.sample().own.readable & 1 != 0;
        }
        if voted_down && reads(c, InputState::Attached) {
            // At the latest: the generation is pushed as the input reads
            // attached, at most this poll's 5 ms and a 5 ms tick before.
            break processed(c) + 2;
        }
        assert!(
            Instant::now() < deadline,
            "the slow replica reads again within 10 s"
        );
        std::thread::sleep(Duration::from_millis(5));
    };
    assert!(voted_down, "the slow replica voted the input unreadable");
    assert!(others_up, "the others voted the input readable throughout");
    let from = (rejoined * B + 480).div_ceil(PAGE);
    // The earliest page the rejoin can lie in.
    let rejoin_page = rejoined.saturating_sub(12) * B / PAGE;
    let end = (from + 6) * PAGE / B;
    while replicas.iter().any(|(e, _)| processed(e) <= end + PAGE / B) {
        collect(&mut pages);
        assert!(Instant::now() < deadline, "pages within 10 s");
        std::thread::sleep(Duration::from_millis(5));
    }
    collect(&mut pages);
    let (mut out, mut left_out) = (0, 0);
    for p in at / PAGE..=end * B / PAGE {
        let (Some(a), Some(b), Some(x)) = (pages[0].get(&p), pages[1].get(&p), pages[2].get(&p))
        else {
            continue;
        };
        let records = [(1, *a), (2, *b), (3, *x)];
        let judged = samplez_replica::verdict::judge(&records, Some(1), &BTreeSet::new());
        assert!(!judged.disagreement, "page {p}: {judged:?}");
        assert!(
            !judged.diverged.contains(&1) && !judged.diverged.contains(&2),
            "page {p}: {judged:?}"
        );
        assert_eq!((a.hash, a.fingerprint), (b.hash, b.fingerprint), "page {p}");
        if (x.hash, x.fingerprint) != (a.hash, a.fingerprint) {
            assert!(p < from, "page {p} differs from {from} on");
            out += 1;
            if x.degraded {
                left_out += 1;
            } else {
                // A page it computed healthy that differs follows its local
                // rejoin and fade-in: the verdicts diverge it, and contact
                // resyncs it.
                assert!(
                    p >= rejoin_page,
                    "page {p} differs, not degraded, before the rejoin at page {}",
                    rejoin_page
                );
                assert!(judged.diverged.contains(&3), "page {p}: {judged:?}");
            }
        }
    }
    assert!(left_out > 0, "{out} pages differed, none degraded");
    let compared = equal_pages(&pages[0], &pages[2], from, end * B / PAGE).unwrap();
    assert!(compared >= 4, "{compared} pages compared from {from}");
    for (e, _) in &replicas {
        assert_eq!(e.counters().generation_late.load(Ordering::Relaxed), 0);
    }
}
