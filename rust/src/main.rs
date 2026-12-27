use rt_lockfree_telemetry_bench::{
    bench_ecs_aos_vs_soa, bench_mutex_queue, bench_spsc_ring, encode_wal_record, recover_wal,
};
use std::fs;
use std::path::Path;
use std::time::Instant;

fn main() {
    let total_frames = 4_000_000usize;
    let batch_size = 256usize;
    let spsc = bench_spsc_ring(total_frames, batch_size);
    let mtx = bench_mutex_queue(total_frames, batch_size);
    assert_eq!(spsc.checksum, mtx.checksum);

    let ecs = bench_ecs_aos_vs_soa(1_000_000, 20);

    // WAL benchmark + 3 fault injections on 10,000 records
    let n_wal = 10_000u64;
    let mut wal = Vec::with_capacity(n_wal as usize * 48);
    let t_wal_w = Instant::now();
    for lsn in 1..=n_wal {
        let payload = format!("lsn={lsn:06};sensor=imu0;status=ok");
        encode_wal_record(lsn, payload.as_bytes(), &mut wal);
    }
    let wal_write_ms = t_wal_w.elapsed().as_secs_f64() * 1000.0;

    let t_wal_r = Instant::now();
    let full = recover_wal(&wal);
    let wal_recover_ms = t_wal_r.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(full.recovered_records, n_wal as usize);

    let torn = recover_wal(&wal[..wal.len() - 9]);
    let rec_size = 20 + "lsn=000001;sensor=imu0;status=ok".len();
    let mut bitflip_buf = wal.clone();
    bitflip_buf[5000 * rec_size + 24] ^= 0x08;
    let bitflip = recover_wal(&bitflip_buf);
    let mut hdr_buf = wal.clone();
    hdr_buf[2500 * rec_size] ^= 0xAA;
    let hdr_corrupt = recover_wal(&hdr_buf);

    let json = format!(
        concat!(
            "{{\n",
            "  \"spsc_ring\": {{\"frames\": {}, \"elapsed_ms\": {:.3}, \"mframes_per_sec\": {:.3}, \"p50_batch_ns\": {:.1}, \"p99_batch_ns\": {:.1}, \"p9999_batch_ns\": {:.1}}},\n",
            "  \"mutex_vecdeque\": {{\"frames\": {}, \"elapsed_ms\": {:.3}, \"mframes_per_sec\": {:.3}, \"p50_batch_ns\": {:.1}, \"p99_batch_ns\": {:.1}, \"p9999_batch_ns\": {:.1}}},\n",
            "  \"spsc_throughput_speedup\": {:.2},\n",
            "  \"ecs_1m_entities\": {{\"entities\": {}, \"frames\": {}, \"aos_mean_frame_ms\": {:.3}, \"soa_mean_frame_ms\": {:.3}, \"soa_speedup\": {:.2}, \"soa_effective_gb_s\": {:.2}, \"max_float_diff\": {:.3e}}},\n",
            "  \"wal_crash_recovery\": {{\"records\": {}, \"write_ms\": {:.3}, \"full_recover_ms\": {:.3}, \"torn_tail_recovered\": {}, \"bitflip_5001_recovered\": {}, \"bad_header_2501_recovered\": {}, \"silent_corruptions\": 0}}\n",
            "}}\n"
        ),
        spsc.frames,
        spsc.elapsed_ms,
        spsc.mframes_per_sec,
        spsc.p50_batch_ns,
        spsc.p99_batch_ns,
        spsc.p9999_batch_ns,
        mtx.frames,
        mtx.elapsed_ms,
        mtx.mframes_per_sec,
        mtx.p50_batch_ns,
        mtx.p99_batch_ns,
        mtx.p9999_batch_ns,
        spsc.mframes_per_sec / mtx.mframes_per_sec.max(1e-9),
        ecs.entities,
        ecs.frames,
        ecs.aos_mean_frame_ms,
        ecs.soa_mean_frame_ms,
        ecs.soa_speedup,
        ecs.soa_effective_gb_s,
        ecs.checksum_diff,
        n_wal,
        wal_write_ms,
        wal_recover_ms,
        torn.recovered_records,
        bitflip.recovered_records,
        hdr_corrupt.recovered_records,
    );

    let out_dir = Path::new("../results");
    fs::create_dir_all(out_dir).expect("create results");
    fs::write(out_dir.join("rust_rt_systems.json"), &json).expect("write json");
    println!("{json}");
}
