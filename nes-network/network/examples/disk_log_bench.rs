//! Throughput benchmark for the disk based backup log writer (`GenericDiskBasedLogWriter`).
//!
//! Spawns N writers, each on its own OS thread with its own single-threaded tokio runtime that runs
//! the real writer event loop plus a producer keeping the writer saturated. Writers are spread
//! round-robin over the given targets, so several disks can be benchmarked at once.
//!
//! Throughput is measured on the block devices backing the targets (sectors written and busy time
//! from /proc/diskstats), so it includes filesystem metadata/journal writes, and also any writes of
//! other processes to the same devices. The bytes acknowledged (fsync'ed) by the writers are shown
//! next to it for comparison.
//!
//!   cargo run --release --example disk_log_bench -- -n 4 -p /mnt/nvme0 -p /dev/nvme1n1 -d 20
//!
//! A target is either a directory or a block device / partition, in which case the benchmark writes
//! below the mount point of that device. CPU utilization is read from /proc and reported as
//! process CPU (includes tokio blocking-pool threads used for `sync_file_range`) and as the busy
//! fraction of the writer threads themselves.
//!
//! Disk usage per target is bounded by `--limit` (default: half the free space): every writer rotates
//! its log epoch (end epoch + complete epoch, which deletes the previous one, as after a checkpoint)
//! whenever it appended a third of its share of the limit.

use nes_network::log_bench::BenchLogWriter;
use nes_network::protocol::TupleBuffer;
use std::os::unix::fs::{FileTypeExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;

const USAGE: &str = "\
usage: disk_log_bench [options]
  -n, --writers N        number of parallel writers / threads      (default 1)
  -p, --path P           target dir or block device, repeatable     (default ./disk_log_bench)
  -d, --duration S       measured seconds                           (default 10)
  -w, --warmup S         warmup seconds excluded from the result    (default 2)
  -b, --buffer-size B    payload bytes per buffer, k/m suffix ok    (default 64k)
  -i, --inflight B       max unacked bytes over all writers, split  (default 1g)
                         evenly between the writers, k/m/g ok
  -l, --limit B          max disk space per target, k/m/g ok        (default 50% of free space)
      --keep            do not delete the written logs afterwards";

struct Args {
    writers: usize,
    paths: Vec<PathBuf>,
    duration: u64,
    warmup: u64,
    buffer_size: usize,
    inflight: u64,
    limit: Option<u64>,
    keep: bool,
}

fn parse_size(s: &str) -> u64 {
    let s = s.to_ascii_lowercase();
    let (num, mul) = match s.chars().last() {
        Some('k') => (&s[..s.len() - 1], 1u64 << 10),
        Some('m') => (&s[..s.len() - 1], 1 << 20),
        Some('g') => (&s[..s.len() - 1], 1 << 30),
        _ => (&s[..], 1),
    };
    num.parse::<u64>().unwrap_or_else(|_| die(&format!("invalid size '{s}'"))) * mul
}

fn die(msg: &str) -> ! {
    eprintln!("{msg}\n\n{USAGE}");
    std::process::exit(1)
}

fn parse_args() -> Args {
    let mut a = Args {
        writers: 1,
        paths: vec![],
        duration: 10,
        warmup: 2,
        buffer_size: 64 << 10,
        inflight: 1 << 30, // total, divided between the writers
        limit: None,
        keep: false,
    };
    let mut it = std::env::args().skip(1);
    while let Some(flag) = it.next() {
        let mut val = || it.next().unwrap_or_else(|| die(&format!("missing value for {flag}")));
        match flag.as_str() {
            "-n" | "--writers" => a.writers = val().parse().unwrap_or_else(|_| die("invalid -n")),
            "-p" | "--path" => a.paths.push(PathBuf::from(val())),
            "-d" | "--duration" => a.duration = val().parse().unwrap_or_else(|_| die("invalid -d")),
            "-w" | "--warmup" => a.warmup = val().parse().unwrap_or_else(|_| die("invalid -w")),
            "-b" | "--buffer-size" => a.buffer_size = parse_size(&val()) as usize,
            "-i" | "--inflight" => a.inflight = parse_size(&val()),
            "-l" | "--limit" => a.limit = Some(parse_size(&val())),
            "--keep" => a.keep = true,
            "-h" | "--help" => die("disk log writer throughput benchmark"),
            other => die(&format!("unknown argument '{other}'")),
        }
    }
    if a.paths.is_empty() {
        a.paths.push(PathBuf::from("disk_log_bench"));
    }
    if a.writers == 0 || a.duration == 0 {
        die("writers and duration must be > 0");
    }
    a
}

/// Resolves a block device to the directory `<mountpoint>/disk_log_bench`; directories are used as is.
fn resolve_target(path: &Path) -> PathBuf {
    let Ok(meta) = std::fs::metadata(path) else {
        return path.to_path_buf(); // not existing yet: a directory that will be created
    };
    if !meta.file_type().is_block_device() {
        return path.to_path_buf();
    }
    let dev = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let rdev = meta.rdev();
    let mounts = std::fs::read_to_string("/proc/self/mounts").expect("cannot read /proc/self/mounts");
    for line in mounts.lines() {
        let mut fields = line.split_whitespace();
        let (Some(src), Some(mnt)) = (fields.next(), fields.next()) else { continue };
        let mnt = mnt.replace("\\040", " ");
        let same_dev = std::fs::canonicalize(src).is_ok_and(|s| s == dev)
            || std::fs::metadata(&mnt).is_ok_and(|m| m.dev() == rdev);
        if same_dev {
            return Path::new(&mnt).join("disk_log_bench");
        }
    }
    die(&format!("block device {} is not mounted", path.display()))
}

/// Bytes available to unprivileged users on the filesystem holding `path`.
fn free_space(path: &Path) -> u64 {
    let c_path = std::ffi::CString::new(path.as_os_str().as_encoded_bytes()).expect("path contains NUL");
    let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statvfs(c_path.as_ptr(), &mut st) } != 0 {
        die(&format!("statvfs({}) failed: {}", path.display(), std::io::Error::last_os_error()));
    }
    st.f_bavail as u64 * st.f_frsize as u64
}

/// Name (as in /proc/diskstats) of the block device holding `path`.
fn block_device_of(path: &Path) -> Result<String, String> {
    let dev = std::fs::metadata(path).map_err(|e| format!("cannot stat {}: {e}", path.display()))?.dev();
    let (major, minor) = (libc::major(dev), libc::minor(dev));

    // regular block device backed filesystems (ext4, xfs, ...): st_dev is the device itself
    if major != 0
        && let Ok(link) = std::fs::read_link(format!("/sys/dev/block/{major}:{minor}"))
        && let Some(name) = link.file_name()
    {
        return Ok(name.to_string_lossy().into_owned());
    }

    // filesystems with anonymous device numbers (btrfs, ...): use the mount source from mountinfo
    // line format: id parent maj:min root mountpoint opts [optional...] - fstype source superopts
    let mountinfo = std::fs::read_to_string("/proc/self/mountinfo").expect("cannot read /proc/self/mountinfo");
    let wanted = format!("{major}:{minor}");
    for line in mountinfo.lines() {
        if line.split_whitespace().nth(2) != Some(wanted.as_str()) {
            continue;
        }
        let source = line.split(" - ").nth(1).and_then(|rest| rest.split_whitespace().nth(1));
        if let Some(source) = source
            && let Ok(dev_path) = std::fs::canonicalize(source)
            && std::fs::metadata(&dev_path).is_ok_and(|m| m.file_type().is_block_device())
            && let Some(name) = dev_path.file_name()
        {
            return Ok(name.to_string_lossy().into_owned());
        }
    }
    Err(format!("{} is not on a block device (tmpfs/overlay/network fs?), cannot measure disk throughput", path.display()))
}

/// Per device counters from /proc/diskstats.
#[derive(Clone, Copy, Default)]
struct DiskCounters {
    sectors_written: u64, // always 512 byte units
    io_ticks_ms: u64,     // time the device had I/O in flight
}

fn disk_counters(devices: &[String]) -> Vec<DiskCounters> {
    let stats = std::fs::read_to_string("/proc/diskstats").expect("cannot read /proc/diskstats");
    let mut out = vec![DiskCounters::default(); devices.len()];
    for line in stats.lines() {
        // maj min name rd_ios rd_merges rd_sectors rd_ticks wr_ios wr_merges wr_sectors wr_ticks in_flight io_ticks ...
        let f: Vec<&str> = line.split_whitespace().collect();
        let Some(i) = f.get(2).and_then(|name| devices.iter().position(|d| d == name)) else { continue };
        let field = |i: usize| f.get(i).and_then(|v| v.parse::<u64>().ok()).unwrap_or(0);
        out[i] = DiskCounters { sectors_written: field(9), io_ticks_ms: field(12) };
    }
    out
}

/// Set by SIGINT / SIGTERM so an interrupted run still stops the writers and cleans up.
static INTERRUPTED: AtomicBool = AtomicBool::new(false);

extern "C" fn on_signal(signal: libc::c_int) {
    INTERRUPTED.store(true, Ordering::Relaxed);
    // a second Ctrl+C kills the process right away
    unsafe { libc::signal(signal, libc::SIG_DFL) };
}

/// Deletes the benchmark's run directories (and parent directories it created, if empty) when run
/// or dropped, so logs are also removed if `main` panics. `--keep` disables it.
struct Cleanup {
    keep: bool,
    /// (run dir, first ancestor that did not exist before the benchmark created it)
    dirs: Vec<(PathBuf, Option<PathBuf>)>,
}

impl Cleanup {
    /// Creates `run_dir` and registers it for cleanup.
    fn create(&mut self, run_dir: PathBuf) -> std::io::Result<()> {
        let created_root = run_dir.ancestors().skip(1).take_while(|p| !p.as_os_str().is_empty() && !p.exists()).last();
        let created_root = created_root.map(Path::to_path_buf);
        std::fs::create_dir_all(&run_dir)?;
        self.dirs.push((run_dir, created_root));
        Ok(())
    }

    fn run(&mut self) {
        if self.keep {
            for (dir, _) in self.dirs.drain(..) {
                println!("kept logs in {}", dir.display());
            }
            return;
        }
        for (dir, created_root) in self.dirs.drain(..) {
            match std::fs::remove_dir_all(&dir) {
                Ok(()) => println!("removed {}", dir.display()),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => eprintln!("failed to remove {}: {e}", dir.display()),
            }
            // remove the parents we created, as long as they are empty (another run may still use them)
            if let Some(root) = created_root {
                for parent in dir.ancestors().skip(1) {
                    if std::fs::remove_dir(parent).is_err() || parent == root {
                        break;
                    }
                }
            }
        }
    }
}

impl Drop for Cleanup {
    fn drop(&mut self) {
        self.run();
    }
}

/// Writer counters shared with the monitor.
#[derive(Default)]
struct WriterStats {
    acked_bytes: AtomicU64,
    rotations: AtomicU64,
    tid: AtomicI32,
}

/// Sum of utime + stime in clock ticks, from a /proc/.../stat file.
fn cpu_ticks(stat_path: &str) -> u64 {
    let Ok(s) = std::fs::read_to_string(stat_path) else { return 0 };
    // fields after the ')' closing the comm: state(3) ... utime(14) stime(15)
    let rest = &s[s.rfind(')').map_or(0, |i| i + 2)..];
    let f: Vec<&str> = rest.split_whitespace().collect();
    f.get(11).and_then(|v| v.parse::<u64>().ok()).unwrap_or(0)
        + f.get(12).and_then(|v| v.parse::<u64>().ok()).unwrap_or(0)
}

#[derive(Clone)]
struct Sample {
    at: Instant,
    disks: Vec<DiskCounters>,
    acked_bytes: u64,
    process_ticks: u64,
    thread_ticks: Vec<u64>,
}

fn sample(stats: &[Arc<WriterStats>], devices: &[String]) -> Sample {
    Sample {
        at: Instant::now(),
        disks: disk_counters(devices),
        acked_bytes: stats.iter().map(|s| s.acked_bytes.load(Ordering::Relaxed)).sum(),
        process_ticks: cpu_ticks("/proc/self/stat"),
        thread_ticks: stats
            .iter()
            .map(|s| cpu_ticks(&format!("/proc/self/task/{}/stat", s.tid.load(Ordering::Relaxed))))
            .collect(),
    }
}

struct Delta {
    secs: f64,
    disk_mbs: f64,
    per_device_mbs: Vec<f64>,
    per_device_util: Vec<f64>,
    acked_mbs: f64,
    process_cores: f64,
    writer_thread_busy: f64,
}

fn delta(a: &Sample, b: &Sample, clk_tck: f64) -> Delta {
    let secs = b.at.duration_since(a.at).as_secs_f64();
    let mb = |bytes: u64| bytes as f64 / secs / (1 << 20) as f64;
    let per_device_mbs: Vec<f64> = (a.disks.iter().zip(&b.disks))
        .map(|(a, b)| mb(b.sectors_written.saturating_sub(a.sectors_written) * 512))
        .collect();
    let per_device_util = (a.disks.iter().zip(&b.disks))
        .map(|(a, b)| b.io_ticks_ms.saturating_sub(a.io_ticks_ms) as f64 / 1000.0 / secs)
        .collect();
    let n = a.thread_ticks.len();
    let thread_ticks: u64 = (0..n).map(|w| b.thread_ticks[w].saturating_sub(a.thread_ticks[w])).sum();
    Delta {
        secs,
        disk_mbs: per_device_mbs.iter().sum(),
        per_device_mbs,
        per_device_util,
        acked_mbs: mb(b.acked_bytes - a.acked_bytes),
        process_cores: (b.process_ticks - a.process_ticks) as f64 / clk_tck / secs,
        writer_thread_busy: thread_ticks as f64 / clk_tck / secs / n as f64,
    }
}

fn writer_thread(
    dir: PathBuf,
    payload: usize,
    inflight_limit: u64,
    epoch_budget: u64,
    stats: Arc<WriterStats>,
    stop: Arc<AtomicBool>,
    cancel: CancellationToken,
) {
    stats.tid.store(unsafe { libc::gettid() }, Ordering::Relaxed);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("failed to build runtime");

    let template = TupleBuffer {
        sequence_number: 0,
        predecessor: 0,
        origin_id: 0,
        watermark: 0,
        chunk_number: 0,
        origin_epoch: 0,
        number_of_tuples: payload as u64 / 8,
        last_chunk: true,
        data: (0..payload).map(|i| (i * 31 % 251) as u8).collect(),
        child_buffers: vec![],
        closing: false,
        barriers: vec![],
        trace: vec![],
    };
    // on-disk size of one buffer (CBOR); sequence numbers are varints, so this is approximate
    let entry_size = serde_cbor::to_vec(&template).expect("cbor").len() as u64;

    rt.block_on(async move {
        let (writer, run, mut acks) = BenchLogWriter::new(dir, cancel.clone());
        let producer = async {
            let mut seq = 0u64;
            let mut inflight = 0u64;
            let mut epoch_bytes = 0u64;
            while !stop.load(Ordering::Relaxed) {
                while inflight < inflight_limit {
                    let mut buffer = template.clone();
                    seq += 1;
                    buffer.sequence_number = seq;
                    writer.append(buffer);
                    inflight += entry_size;
                    epoch_bytes += entry_size;
                    if epoch_bytes >= epoch_budget {
                        writer.rotate_epoch();
                        epoch_bytes = 0;
                        stats.rotations.fetch_add(1, Ordering::Relaxed);
                    }
                }
                // wait for the next flush to acknowledge buffers, then drain all pending acks
                let mut acked = match acks.recv().await {
                    Some(_) => 1u64,
                    None => break,
                };
                while acks.try_recv().is_ok() {
                    acked += 1;
                }
                inflight -= acked * entry_size;
                stats.acked_bytes.fetch_add(acked * entry_size, Ordering::Relaxed);
            }
            cancel.cancel();
        };
        tokio::join!(run, producer);
    });
}

fn main() {
    let args = parse_args();
    let clk_tck = unsafe { libc::sysconf(libc::_SC_CLK_TCK) } as f64;
    let targets: Vec<PathBuf> = args.paths.iter().map(|p| resolve_target(p)).collect();

    println!(
        "writers={} buffer={}B inflight={}MiB total, {}MiB/writer warmup={}s duration={}s",
        args.writers,
        args.buffer_size,
        args.inflight >> 20,
        (args.inflight / args.writers as u64) >> 20,
        args.warmup,
        args.duration
    );
    unsafe {
        libc::signal(libc::SIGINT, on_signal as libc::sighandler_t);
        libc::signal(libc::SIGTERM, on_signal as libc::sighandler_t);
    }

    let mut cleanup = Cleanup { keep: args.keep, dirs: vec![] };
    let mut run_dirs = vec![];
    // distinct block devices backing the targets (several targets may share one)
    let mut devices: Vec<String> = vec![];
    let inflight_per_writer = (args.inflight / args.writers as u64).max(1);
    // per target: (epoch budget, inflight limit) of each of its writers
    let mut writer_limits = vec![];
    for (t, target) in targets.iter().enumerate() {
        let writers = (t..args.writers).step_by(targets.len()).count().max(1) as u64;
        let run_dir = target.join(format!("run-{}", std::process::id()));
        if let Err(e) = cleanup.create(run_dir.clone()) {
            cleanup.run(); // die() exits without running destructors
            die(&format!("cannot create {}: {e}", run_dir.display()));
        }

        let device = block_device_of(&run_dir).unwrap_or_else(|e| {
            cleanup.run();
            die(&e)
        });
        if !devices.contains(&device) {
            devices.push(device.clone());
        }

        let free = free_space(&run_dir);
        let limit = args.limit.unwrap_or(free / 2);
        if limit > free {
            cleanup.run();
            die(&format!("limit {}MiB exceeds free space {}MiB on {}", limit >> 20, free >> 20, target.display()));
        }
        // a writer holds at most its current epoch, the previous one until its deletion is processed and
        // writes racing the rotation (bounded by the inflight window), so each gets a third of its share
        let epoch_budget = (limit / writers / 3).max(1);
        let inflight = inflight_per_writer.min(epoch_budget);
        if inflight < inflight_per_writer {
            println!("target {t}: inflight/writer reduced to {}MiB to respect the disk limit", inflight >> 20);
        }
        println!(
            "target {t}: {} on /dev/{device} ({writers} writers, limit {}MiB of {}MiB free, epoch rotation every {}MiB/writer)",
            target.display(),
            limit >> 20,
            free >> 20,
            epoch_budget >> 20
        );
        run_dirs.push(run_dir);
        writer_limits.push((epoch_budget, inflight));
    }

    let stop = Arc::new(AtomicBool::new(false));
    let stats: Vec<Arc<WriterStats>> = (0..args.writers).map(|_| Arc::default()).collect();
    let threads: Vec<_> = (0..args.writers)
        .map(|w| {
            let dir = run_dirs[w % targets.len()].join(format!("writer-{w}"));
            let (stats, stop) = (stats[w].clone(), stop.clone());
            let payload = args.buffer_size;
            let (epoch_budget, inflight) = writer_limits[w % targets.len()];
            std::thread::Builder::new()
                .name(format!("log-writer-{w}"))
                .spawn(move || {
                    writer_thread(dir, payload, inflight, epoch_budget, stats, stop, CancellationToken::new())
                })
                .expect("failed to spawn writer thread")
        })
        .collect();

    // wait until every writer published its tid
    while stats.iter().any(|s| s.tid.load(Ordering::Relaxed) == 0) {
        std::thread::yield_now();
    }

    let header = |label: &str| {
        let per_device: String = devices.iter().map(|d| format!(" {:>14} {:>5}", format!("{d} MiB/s"), "util")).collect();
        println!(
            "{label:>6} {:>10}{per_device} {:>11} {:>10} {:>13} {:>13}",
            "disk MiB/s", "acked MiB/s", "proc cores", "proc %/thread", "writer busy %"
        );
    };
    let row = |label: String, d: &Delta, n: usize| {
        let per_device: String = (d.per_device_mbs.iter().zip(&d.per_device_util))
            .map(|(m, u)| format!(" {m:>14.1} {:>4.0}%", u * 100.0))
            .collect();
        println!(
            "{label:>6} {:>10.1}{per_device} {:>11.1} {:>10.2} {:>12.1}% {:>12.1}%",
            d.disk_mbs,
            d.acked_mbs,
            d.process_cores,
            d.process_cores / n as f64 * 100.0,
            d.writer_thread_busy * 100.0
        );
    };

    header("t[s]");
    let start = Instant::now();
    let mut prev = sample(&stats, &devices);
    let mut measure_start = (args.warmup == 0).then(|| prev.clone());
    'monitor: for sec in 1..=(args.warmup + args.duration) {
        let tick = start + Duration::from_secs(sec);
        while Instant::now() < tick {
            if INTERRUPTED.load(Ordering::Relaxed) {
                println!("interrupted, stopping writers");
                break 'monitor;
            }
            std::thread::sleep(tick.saturating_duration_since(Instant::now()).min(Duration::from_millis(100)));
        }
        let now = sample(&stats, &devices);
        let label = if sec <= args.warmup { format!("w{sec}") } else { format!("{}", sec - args.warmup) };
        row(label, &delta(&prev, &now, clk_tck), args.writers);
        if sec == args.warmup {
            measure_start = Some(now.clone());
        }
        prev = now;
    }
    let first = measure_start.unwrap_or_else(|| prev.clone());
    let total = delta(&first, &prev, clk_tck);

    stop.store(true, Ordering::Relaxed);
    for (w, t) in threads.into_iter().enumerate() {
        if t.join().is_err() {
            eprintln!("writer {w} panicked");
        }
    }

    if total.secs < 0.5 {
        println!("no measurement interval completed");
        return; // cleanup runs on drop
    }
    println!("\n=== summary over {:.1}s ===", total.secs);
    header("");
    row("total".into(), &total, args.writers);
    println!(
        "per writer: {:.1} MiB/s on disk | process CPU {:.2} cores = {:.1}% of {} writer threads | writer threads busy {:.1}%",
        total.disk_mbs / args.writers as f64,
        total.process_cores,
        total.process_cores / args.writers as f64 * 100.0,
        args.writers,
        total.writer_thread_busy * 100.0
    );
    let rotations: u64 = stats.iter().map(|s| s.rotations.load(Ordering::Relaxed)).sum();
    println!("epoch rotations (whole run incl. warmup): {rotations}");

    cleanup.run();
}
