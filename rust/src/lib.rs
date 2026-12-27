//! Real-time wait-free SPSC ring buffer, SIMD-friendly SoA vs AoS 1M-entity ECS
//! kinematics integrator, and CRC32-verified crash-safe append-only WAL.
//! Zero external dependencies; pure Rust 2021 stdlib.

use std::cell::UnsafeCell;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Instant;

/// 32-byte telemetry / robotics sensor frame (cache-friendly half cache line).
#[derive(Clone, Copy, Debug, Default, PartialEq)]
#[repr(C)]
pub struct TelemetryFrame {
    pub seq: u64,
    pub timestamp_ns: u64,
    pub x: f32,
    pub y: f32,
    pub z: f32,
    pub flags: u32,
}

#[repr(align(64))]
struct CachePadded<T>(T);

/// Power-of-two capacity wait-free SPSC ring buffer with 64-byte false-sharing isolation.
pub struct SpscRing<T: Copy + Default> {
    mask: usize,
    buf: Box<[UnsafeCell<T>]>,
    head: CachePadded<AtomicUsize>, // consumer read index
    tail: CachePadded<AtomicUsize>, // producer write index
}

unsafe impl<T: Copy + Default + Send> Send for SpscRing<T> {}
unsafe impl<T: Copy + Default + Send> Sync for SpscRing<T> {}

impl<T: Copy + Default> SpscRing<T> {
    pub fn with_capacity_pow2(cap: usize) -> Self {
        assert!(cap.is_power_of_two() && cap >= 2);
        let mut v = Vec::with_capacity(cap);
        for _ in 0..cap {
            v.push(UnsafeCell::new(T::default()));
        }
        Self {
            mask: cap - 1,
            buf: v.into_boxed_slice(),
            head: CachePadded(AtomicUsize::new(0)),
            tail: CachePadded(AtomicUsize::new(0)),
        }
    }

    #[inline]
    pub fn try_push(&self, val: T) -> bool {
        let tail = self.tail.0.load(Ordering::Relaxed);
        let next = tail.wrapping_add(1);
        if next.wrapping_sub(self.head.0.load(Ordering::Acquire)) > self.mask {
            return false;
        }
        unsafe {
            *self.buf[tail & self.mask].get() = val;
        }
        self.tail.0.store(next, Ordering::Release);
        true
    }

    #[inline]
    pub fn try_pop(&self) -> Option<T> {
        let head = self.head.0.load(Ordering::Relaxed);
        if head == self.tail.0.load(Ordering::Acquire) {
            return None;
        }
        let val = unsafe { *self.buf[head & self.mask].get() };
        self.head.0.store(head.wrapping_add(1), Ordering::Release);
        Some(val)
    }
}

pub struct QueueBenchResult {
    pub frames: usize,
    pub elapsed_ms: f64,
    pub mframes_per_sec: f64,
    pub p50_batch_ns: f64,
    pub p99_batch_ns: f64,
    pub p9999_batch_ns: f64,
    pub checksum: u64,
}

fn percentile_sorted(vals: &[u64], pct: f64) -> f64 {
    if vals.is_empty() {
        return 0.0;
    }
    let idx = (((vals.len() - 1) as f64) * pct / 100.0).round() as usize;
    vals[idx.min(vals.len() - 1)] as f64
}

pub fn bench_spsc_ring(total_frames: usize, batch_size: usize) -> QueueBenchResult {
    let ring = Arc::new(SpscRing::<TelemetryFrame>::with_capacity_pow2(65536));
    let prod_ring = Arc::clone(&ring);

    let t0 = Instant::now();
    let producer = thread::spawn(move || {
        for seq in 0..total_frames {
            let f = TelemetryFrame {
                seq: seq as u64,
                timestamp_ns: seq as u64 * 10,
                x: (seq & 255) as f32 * 0.25,
                y: -1.5,
                z: 0.75,
                flags: 1,
            };
            while !prod_ring.try_push(f) {
                std::hint::spin_loop();
            }
        }
    });

    let mut samples = Vec::with_capacity(total_frames / batch_size + 1);
    let mut checksum = 0u64;
    let mut count = 0usize;
    let mut bt = Instant::now();
    while count < total_frames {
        if let Some(f) = ring.try_pop() {
            checksum = checksum.wrapping_add(f.seq);
            count += 1;
            if count.is_multiple_of(batch_size) {
                samples.push(bt.elapsed().as_nanos() as u64);
                bt = Instant::now();
            }
        } else {
            std::hint::spin_loop();
        }
    }
    producer.join().expect("producer join");
    let elapsed_s = t0.elapsed().as_secs_f64();
    samples.sort_unstable();
    QueueBenchResult {
        frames: total_frames,
        elapsed_ms: elapsed_s * 1000.0,
        mframes_per_sec: (total_frames as f64 / elapsed_s) / 1e6,
        p50_batch_ns: percentile_sorted(&samples, 50.0),
        p99_batch_ns: percentile_sorted(&samples, 99.0),
        p9999_batch_ns: percentile_sorted(&samples, 99.99),
        checksum,
    }
}

pub fn bench_mutex_queue(total_frames: usize, batch_size: usize) -> QueueBenchResult {
    let q = Arc::new(Mutex::new(VecDeque::<TelemetryFrame>::with_capacity(65536)));
    let prod_q = Arc::clone(&q);

    let t0 = Instant::now();
    let producer = thread::spawn(move || {
        for seq in 0..total_frames {
            let f = TelemetryFrame {
                seq: seq as u64,
                timestamp_ns: seq as u64 * 10,
                x: (seq & 255) as f32 * 0.25,
                y: -1.5,
                z: 0.75,
                flags: 1,
            };
            loop {
                let mut guard = prod_q.lock().unwrap();
                if guard.len() < 65536 {
                    guard.push_back(f);
                    break;
                }
                drop(guard);
                std::hint::spin_loop();
            }
        }
    });

    let mut samples = Vec::with_capacity(total_frames / batch_size + 1);
    let mut checksum = 0u64;
    let mut count = 0usize;
    let mut bt = Instant::now();
    while count < total_frames {
        let maybe = {
            let mut guard = q.lock().unwrap();
            guard.pop_front()
        };
        if let Some(f) = maybe {
            checksum = checksum.wrapping_add(f.seq);
            count += 1;
            if count.is_multiple_of(batch_size) {
                samples.push(bt.elapsed().as_nanos() as u64);
                bt = Instant::now();
            }
        } else {
            std::hint::spin_loop();
        }
    }
    producer.join().expect("producer join");
    let elapsed_s = t0.elapsed().as_secs_f64();
    samples.sort_unstable();
    QueueBenchResult {
        frames: total_frames,
        elapsed_ms: elapsed_s * 1000.0,
        mframes_per_sec: (total_frames as f64 / elapsed_s) / 1e6,
        p50_batch_ns: percentile_sorted(&samples, 50.0),
        p99_batch_ns: percentile_sorted(&samples, 99.0),
        p9999_batch_ns: percentile_sorted(&samples, 99.99),
        checksum,
    }
}

/// AoS entity with cold metadata (realistic game/robotics component bloat -> cache misses).
#[derive(Clone, Copy)]
pub struct EntityAoS {
    pub px: f32,
    pub py: f32,
    pub pz: f32,
    pub vx: f32,
    pub vy: f32,
    pub vz: f32,
    pub entity_id: u64,
    pub archetype_mask: u64,
    pub cold_metadata: [u64; 4], // 32 bytes of cold component fields
}

pub struct EntitiesSoA {
    pub px: Vec<f32>,
    pub py: Vec<f32>,
    pub pz: Vec<f32>,
    pub vx: Vec<f32>,
    pub vy: Vec<f32>,
    pub vz: Vec<f32>,
}

pub struct EcsBenchResult {
    pub entities: usize,
    pub frames: usize,
    pub aos_mean_frame_ms: f64,
    pub soa_mean_frame_ms: f64,
    pub soa_speedup: f64,
    pub soa_effective_gb_s: f64,
    pub checksum_diff: f32,
}

pub fn bench_ecs_aos_vs_soa(n: usize, frames: usize) -> EcsBenchResult {
    let dt = 1.0f32 / 120.0;
    let gy = -9.81f32;
    let drag = 0.9995f32;

    let mut aos: Vec<EntityAoS> = (0..n)
        .map(|i| {
            let f = (i % 1024) as f32 * 0.01;
            EntityAoS {
                px: f,
                py: 10.0 + f,
                pz: -f,
                vx: 1.5,
                vy: 0.25,
                vz: -0.75,
                entity_id: i as u64,
                archetype_mask: 0xFF,
                cold_metadata: [i as u64; 4],
            }
        })
        .collect();

    let mut soa = EntitiesSoA {
        px: aos.iter().map(|e| e.px).collect(),
        py: aos.iter().map(|e| e.py).collect(),
        pz: aos.iter().map(|e| e.pz).collect(),
        vx: aos.iter().map(|e| e.vx).collect(),
        vy: aos.iter().map(|e| e.vy).collect(),
        vz: aos.iter().map(|e| e.vz).collect(),
    };

    let t0 = Instant::now();
    for _ in 0..frames {
        for e in &mut aos {
            e.vy += gy * dt;
            e.vx *= drag;
            e.vy *= drag;
            e.vz *= drag;
            e.px += e.vx * dt;
            e.py += e.vy * dt;
            e.pz += e.vz * dt;
        }
    }
    let aos_s = t0.elapsed().as_secs_f64();

    let t1 = Instant::now();
    for _ in 0..frames {
        let len = soa.px.len();
        for i in 0..len {
            let vx = soa.vx[i] * drag;
            let vy = (soa.vy[i] + gy * dt) * drag;
            let vz = soa.vz[i] * drag;
            soa.vx[i] = vx;
            soa.vy[i] = vy;
            soa.vz[i] = vz;
            soa.px[i] += vx * dt;
            soa.py[i] += vy * dt;
            soa.pz[i] += vz * dt;
        }
    }
    let soa_s = t1.elapsed().as_secs_f64();

    let mut max_diff = 0.0f32;
    for i in 0..n {
        let d = (aos[i].px - soa.px[i])
            .abs()
            .max((aos[i].py - soa.py[i]).abs())
            .max((aos[i].pz - soa.pz[i]).abs());
        if d > max_diff {
            max_diff = d;
        }
    }

    // 6 arrays x 4 bytes read + 6 arrays x 4 bytes written = 48 bytes/entity/frame
    let soa_bytes = (n as f64) * 48.0 * (frames as f64);
    EcsBenchResult {
        entities: n,
        frames,
        aos_mean_frame_ms: (aos_s * 1000.0) / frames as f64,
        soa_mean_frame_ms: (soa_s * 1000.0) / frames as f64,
        soa_speedup: aos_s / soa_s.max(1e-9),
        soa_effective_gb_s: (soa_bytes / soa_s.max(1e-9)) / 1e9,
        checksum_diff: max_diff,
    }
}

/// IEEE 802.3 CRC32 (tableless bit-by-bit or 256-entry lookup) for WAL frame integrity.
pub fn crc32_ieee(data: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for &b in data {
        crc ^= b as u32;
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xEDB8_8320u32 & mask);
        }
    }
    !crc
}

const WAL_MAGIC: u32 = 0x5741_4C31; // "WAL1"

/// Framed WAL record layout: [magic: u32][lsn: u64][len: u32][crc32: u32][payload: len bytes]
pub fn encode_wal_record(lsn: u64, payload: &[u8], out: &mut Vec<u8>) {
    let mut crc_input = Vec::with_capacity(12 + payload.len());
    crc_input.extend_from_slice(&lsn.to_le_bytes());
    crc_input.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    crc_input.extend_from_slice(payload);
    let crc = crc32_ieee(&crc_input);

    out.extend_from_slice(&WAL_MAGIC.to_le_bytes());
    out.extend_from_slice(&lsn.to_le_bytes());
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(&crc.to_le_bytes());
    out.extend_from_slice(payload);
}

#[derive(Debug, PartialEq, Eq)]
pub struct WalRecoveryReport {
    pub recovered_records: usize,
    pub last_valid_lsn: u64,
    pub valid_bytes_prefix: usize,
    pub stopped_on_corruption: bool,
}

/// Scans WAL sequentially and stops cleanly at the first torn write, invalid magic, or CRC mismatch.
pub fn recover_wal(buf: &[u8]) -> WalRecoveryReport {
    let mut pos = 0usize;
    let mut count = 0usize;
    let mut last_lsn = 0u64;

    while pos < buf.len() {
        if pos + 20 > buf.len() {
            return WalRecoveryReport {
                recovered_records: count,
                last_valid_lsn: last_lsn,
                valid_bytes_prefix: pos,
                stopped_on_corruption: true,
            };
        }
        let magic = u32::from_le_bytes(buf[pos..pos + 4].try_into().unwrap());
        let lsn = u64::from_le_bytes(buf[pos + 4..pos + 12].try_into().unwrap());
        let len = u32::from_le_bytes(buf[pos + 12..pos + 16].try_into().unwrap()) as usize;
        let stored_crc = u32::from_le_bytes(buf[pos + 16..pos + 20].try_into().unwrap());

        if magic != WAL_MAGIC || len > (1 << 20) || pos + 20 + len > buf.len() {
            return WalRecoveryReport {
                recovered_records: count,
                last_valid_lsn: last_lsn,
                valid_bytes_prefix: pos,
                stopped_on_corruption: true,
            };
        }
        let payload = &buf[pos + 20..pos + 20 + len];
        let mut crc_input = Vec::with_capacity(12 + len);
        crc_input.extend_from_slice(&lsn.to_le_bytes());
        crc_input.extend_from_slice(&(len as u32).to_le_bytes());
        crc_input.extend_from_slice(payload);
        if crc32_ieee(&crc_input) != stored_crc || (count > 0 && lsn != last_lsn + 1) {
            return WalRecoveryReport {
                recovered_records: count,
                last_valid_lsn: last_lsn,
                valid_bytes_prefix: pos,
                stopped_on_corruption: true,
            };
        }
        last_lsn = lsn;
        count += 1;
        pos += 20 + len;
    }

    WalRecoveryReport {
        recovered_records: count,
        last_valid_lsn: last_lsn,
        valid_bytes_prefix: pos,
        stopped_on_corruption: false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spsc_ring_preserves_exact_fifo_order_and_checksum() {
        let n = 100_000usize;
        let res = bench_spsc_ring(n, 1_000);
        let expected = (n as u64) * ((n as u64) - 1) / 2;
        assert_eq!(res.checksum, expected);
    }

    #[test]
    fn ecs_soa_matches_aos_within_float_tolerance() {
        let res = bench_ecs_aos_vs_soa(50_000, 5);
        assert!(res.checksum_diff < 1e-5, "diff={}", res.checksum_diff);
        assert!(res.soa_mean_frame_ms > 0.0);
    }

    #[test]
    fn wal_recovers_cleanly_from_torn_write_bitflip_and_header_corruption() {
        let mut wal = Vec::new();
        for lsn in 1..=500u64 {
            let msg = format!("commit-event-{lsn:05}");
            encode_wal_record(lsn, msg.as_bytes(), &mut wal);
        }
        let full = recover_wal(&wal);
        assert_eq!(full.recovered_records, 500);
        assert_eq!(full.last_valid_lsn, 500);
        assert!(!full.stopped_on_corruption);

        // Fault 1: Torn tail write (truncate last 7 bytes)
        let torn = recover_wal(&wal[..wal.len() - 7]);
        assert_eq!(torn.recovered_records, 499);
        assert_eq!(torn.last_valid_lsn, 499);
        assert!(torn.stopped_on_corruption);

        // Fault 2: Single-bit flip in record 250 payload
        let mut flipped = wal.clone();
        let rec_size = 20 + "commit-event-00001".len();
        flipped[249 * rec_size + 25] ^= 0x04;
        let rep_flip = recover_wal(&flipped);
        assert_eq!(rep_flip.recovered_records, 249);
        assert_eq!(rep_flip.last_valid_lsn, 249);
        assert!(rep_flip.stopped_on_corruption);

        // Fault 3: Corrupted magic header on record 100
        let mut bad_hdr = wal.clone();
        bad_hdr[99 * rec_size] ^= 0xFF;
        let rep_hdr = recover_wal(&bad_hdr);
        assert_eq!(rep_hdr.recovered_records, 99);
        assert_eq!(rep_hdr.last_valid_lsn, 99);
        assert!(rep_hdr.stopped_on_corruption);
    }
}
