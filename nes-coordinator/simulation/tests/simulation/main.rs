/*
    Licensed under the Apache License, Version 2.0 (the "License");
    you may not use this file except in compliance with the License.
    You may obtain a copy of the License at

        https://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing, software
    distributed under the License is distributed on an "AS IS" BASIS,
    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
    See the License for the specific language governing permissions and
    limitations under the License.
*/

//! Every trial runs on a separate thread under a wall-clock timeout, so a stuck simulation cannot hang the test binary.
//! Workspace builds compile the crate without madsim, so most of the test code is behind `cfg(madsim)`.

#![cfg_attr(
    madsim,
    expect(
        clippy::future_not_send,
        reason = "madsim runs every trial on one thread, and workloads share the ledger through a RefCell"
    )
)]

#[cfg(madsim)]
mod config;
#[cfg(madsim)]
mod harness;
#[cfg(madsim)]
mod invariant;
#[cfg(madsim)]
mod ledger;
#[cfg(madsim)]
mod runner;
#[cfg(madsim)]
mod worker;
#[cfg(madsim)]
mod workload;

use libtest_mimic::{Arguments, Trial};

#[cfg(madsim)]
use {
    ahash::AHasher,
    config::TrialFile,
    madsim::Config,
    madsim::runtime::Runtime,
    std::any::Any,
    std::env,
    std::ffi::OsStr,
    std::fs::{self, DirEntry},
    std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
    std::path::Path,
    std::sync::mpsc,
    std::thread,
    std::time::{Duration, UNIX_EPOCH},
    tokio_real::runtime::{Builder as TokioRuntimeBuilder, RngSeed},
    tokio_real::task::unconstrained,
};

#[cfg(all(madsim, not(tokio_unstable)))]
compile_error!("build the simulation with RUSTFLAGS=\"--cfg madsim --cfg tokio_unstable\"");

fn main() {
    let args = Arguments::from_args();

    // `ahash` reads its process-wide hash keys once, from the entropy source,
    // and the simulator replaces that source with the seeded random stream of the running trial.
    // The first trial to hash a value would otherwise spend part of its stream on the keys,
    // and every later trial would get keys that depend on that trial's seed.
    #[cfg(madsim)]
    Runtime::with_seed_and_config(0, Config::default()).block_on(async {
        let _ = AHasher::default();
    });

    #[cfg(madsim)]
    let trials = {
        let env_seed = env::var("MADSIM_TEST_SEED").ok().map(|s| {
            s.parse()
                .unwrap_or_else(|e| panic!("MADSIM_TEST_SEED={s} is not a seed: {e}"))
        });
        let mut trials = discover_trials(env_seed);
        trials.push(simulation_trial(
            "worker_removal::move_worker",
            env_seed.unwrap_or(1),
            async |_| harness::move_worker().await.unwrap(),
        ));
        trials.extend(worker::tests::build_trials());
        trials
    };

    #[cfg(not(madsim))]
    let trials: Vec<Trial> = vec![];

    libtest_mimic::run(&args, trials).exit();
}

#[cfg(madsim)]
fn discover_trials(env_seed: Option<u64>) -> Vec<Trial> {
    let config_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/simulation/configs");

    let mut trials = Vec::new();

    let mut entries: Vec<_> = fs::read_dir(&config_dir)
        .unwrap_or_else(|e| panic!("failed to read config dir {}: {e}", config_dir.display()))
        .map(|e| {
            e.unwrap_or_else(|e| panic!("failed to read an entry of {}: {e}", config_dir.display()))
        })
        .filter(|e| e.path().extension().is_some_and(|ext| ext == "toml"))
        .collect();
    entries.sort_by_key(DirEntry::file_name);

    for entry in entries {
        let path = entry.path();
        let stem = path
            .file_stem()
            .and_then(OsStr::to_str)
            .unwrap_or_else(|| panic!("{} has no UTF-8 file name", path.display()));

        let content = fs::read_to_string(&path)
            .unwrap_or_else(|e| panic!("failed to read {}: {e}", path.display()));
        let file: TrialFile = toml::from_str(&content)
            .unwrap_or_else(|e| panic!("failed to parse {}: {e}", path.display()));

        for cfg in file.trials {
            cfg.validate()
                .unwrap_or_else(|e| panic!("invalid trial in {}: {e}", path.display()));
            let name = format!("{stem}::{}", cfg.title);

            // Two trials can read the same nanosecond, so the trial index times a large odd constant keeps their seeds distinct.
            let seed = env_seed.unwrap_or_else(|| {
                let nanos = UNIX_EPOCH.elapsed().unwrap().as_nanos() as u64;
                nanos ^ (trials.len() as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15)
            });

            trials.push(simulation_trial(name, seed, async move |name| {
                runner::run(name, &cfg).await;
            }));
        }
    }

    trials
}

#[cfg(madsim)]
fn simulation_trial(
    name: impl Into<String>,
    seed: u64,
    simulate: impl AsyncFnOnce(&str) + Send + 'static,
) -> Trial {
    let name = name.into();
    Trial::test(name.clone(), move || {
        run_trial(&name, seed, simulate);
        Ok(())
    })
}

#[cfg(madsim)]
fn run_trial(name: &str, seed: u64, simulate: impl AsyncFnOnce(&str) + Send + 'static) {
    let wall_timeout = env::var("SIM_WALL_TIMEOUT_SECS").map_or(Duration::from_secs(90), |s| {
        Duration::from_secs(s.parse().unwrap_or_else(|e| {
            panic!("SIM_WALL_TIMEOUT_SECS={s} is not a number of seconds: {e}")
        }))
    });
    let trial_name = name.to_string();
    let (tx, rx) = mpsc::channel();
    let _ = thread::Builder::new()
        .name(format!("sim-{name}"))
        .spawn(move || {
            let result = catch_unwind(AssertUnwindSafe(|| {
                let rt = Runtime::with_seed_and_config(seed, Config::default());
                // A tokio runtime that only seeds the trial thread's tokio random generator.
                // The simulator replaces tokio's runtime, but `select!` and watch channels still come from tokio,
                // and they pick branches and waiter slots from a per-thread generator.
                // Tokio seeds that generator from a process-wide counter,
                // so a trial would otherwise depend on how many trials started before it.
                // The only public way to seed it is a runtime's seed, which needs `--cfg tokio_unstable`.
                // NOTE: The trial has to run without tokio's cooperative budget inside this context,
                // because nothing resets the budget between the simulator's task polls.
                TokioRuntimeBuilder::new_current_thread()
                    .rng_seed(RngSeed::from_bytes(&seed.to_le_bytes()))
                    .build()
                    .expect("failed to build the tokio runtime")
                    .block_on(unconstrained(async {
                        rt.block_on(simulate(&trial_name));
                    }));
            }));
            let _ = tx.send(result);
        })
        .expect("failed to spawn trial worker thread");

    let payload: Box<dyn Any + Send> = match rx.recv_timeout(wall_timeout) {
        Ok(Ok(())) => return,
        Ok(Err(payload)) => payload,
        Err(_) => Box::new(format!("{name} timed out after {wall_timeout:?}")),
    };
    eprintln!(
        "\n=== {name} FAILED (seed={seed}) ===\n  reproduce with:\n    RUSTFLAGS=\"--cfg madsim --cfg tokio_unstable\" MADSIM_TEST_SEED={seed} cargo test -p simulation --test simulation -- --exact '{name}'\n"
    );
    resume_unwind(payload);
}
