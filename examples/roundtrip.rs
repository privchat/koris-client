//! For a disposable loopback server only. The harness owns the empty store.
use koris_client::Client;
use std::time::Instant;

#[tokio::main(flavor = "current_thread")]
async fn main() -> anyhow::Result<()> {
    let addr = ([127, 0, 0, 1], std::env::var("KORIS_PORT")?.parse::<u16>()?).into();
    let client = Client::connect(addr, None, None).await?;
    for size in [256usize, 16384] {
        let key = b"cost/key";
        let value = vec![0x5a; size];
        client.put(key, &value).await?;
        for read in [true, false] {
            let mut times = Vec::with_capacity(2000);
            let start = Instant::now();
            for _ in 0..2000 {
                let before = Instant::now();
                if read {
                    anyhow::ensure!(
                        client.get(key).await?.as_ref() == Some(&value),
                        "incorrect value"
                    );
                } else {
                    client.put(key, &value).await?;
                }
                times.push(before.elapsed().as_micros());
            }
            let rate = times.len() as f64 / start.elapsed().as_secs_f64();
            times.sort_unstable();
            println!(
                "op={} size={size} rps={rate:.0} p50_us={} p99_us={} p999_us={}",
                if read { "get" } else { "put" },
                times[999],
                times[1979],
                times[1997]
            );
        }
    }
    client.disconnect().await
}
