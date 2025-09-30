use anyhow::{Context, Result, anyhow};
use chrono::{DateTime, NaiveDate};
use env_logger::Env;
use log::info;
use tradestation::{
    ClientBuilder, Error, Scope,
    market_data::{BarUnit, GetBarsQueryBuilder, StreamBarsQueryBuilder},
    responses::market_data::StreamBarsResp,
    token::Token,
};

#[tokio::main]
async fn main() -> Result<()> {
    // Setup environment and logging
    dotenvy::dotenv()?;
    env_logger::Builder::from_env(Env::default().default_filter_or("info")).init();

    // Extract credential / token environment variables
    let client_id = std::env::var("CLIENT_ID").context("CLIENT_ID not set")?;
    let client_secret = std::env::var("CLIENT_SECRET").context("CLIENT_SECRET not set")?;
    let access_token = std::env::var("ACCESS_TOKEN").context("ACCESS_TOKEN not set")?;
    let id_token = std::env::var("ID_TOKEN").context("ID_TOKEN not set")?;
    let refresh_token = std::env::var("REFRESH_TOKEN").context("REFRESH_TOKEN not set")?;

    // Build the client based on the above
    let client = ClientBuilder::new()
        .credentials(&client_id, &client_secret)
        .with_token(Token {
            access_token,
            refresh_token,
            id_token,
            token_type: String::from("Bearer"),
            scope: vec![Scope::MarketData],
            expires_in: 1200,
        })
        .build()
        .await?;

    // Parameters
    let symbol = std::env::var("SAMPLE_SYMBOL").unwrap_or_else(|_| "SPY".to_string());
    let start = std::env::var("SAMPLE_START").unwrap_or_else(|_| "2024-09-16".to_string());
    let end = std::env::var("SAMPLE_END").unwrap_or_else(|_| "2024-09-20".to_string());
    let minutes: i16 = std::env::var("SAMPLE_MINUTES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1);

    // Build GetBars query (Minute interval)
    let start_d: NaiveDate = NaiveDate::parse_from_str(&start, "%Y-%m-%d")?;
    let end_d: NaiveDate = NaiveDate::parse_from_str(&end, "%Y-%m-%d")?;
    let query = GetBarsQueryBuilder::new()
        .symbol(&symbol)
        .unit(BarUnit::Minute)
        .interval(minutes)
        .first_date(start_d.format("%Y-%m-%d").to_string())
        .last_date(end_d.format("%Y-%m-%d").to_string())
        .build()
        .map_err(|e| anyhow!("GetBarsQueryBuilder build() failed: {}", e))?;

    // Execute get_bars
    info!(
        "calling client.get_bars for symbol={} minutes={} start={} end={}",
        symbol, minutes, start, end
    );
    let t0 = std::time::Instant::now();
    let bars = client
        .get_bars(&query)
        .await
        .map_err(|e| anyhow!("get_bars failed: {}", e))?;
    let elapsed = t0.elapsed().as_millis();

    // Print brief results for reproduction
    println!(
        "ok symbol={} bars={} elapsed_ms={}",
        symbol,
        bars.len(),
        elapsed
    );
    if let Some(first) = bars.first() {
        println!(
            "first bar: {} O:{} H:{} L:{} C:{} V:{}",
            first.time_stamp, first.open, first.high, first.low, first.close, first.total_volume
        );
    }
    if let Some(last) = bars.last() {
        println!(
            "last  bar: {} O:{} H:{} L:{} C:{} V:{}",
            last.time_stamp, last.open, last.high, last.low, last.close, last.total_volume
        );
    }

    // Optional: rough UTC filter print to mirror our production code’s post-filter
    let _ = bars
        .iter()
        .filter_map(|b| DateTime::parse_from_rfc3339(&b.time_stamp).ok())
        .count();

    // Optional: Try to stream live bars
    let query = StreamBarsQueryBuilder::new()
        .symbol(&symbol)
        .unit(BarUnit::Minute)
        .interval(minutes)
        .build()
        .map_err(|e| anyhow!("StreamBarsQueryBuilder build() failed: {}", e))?;
    client
        .stream_bars_into(&query, |stream_event| {
            // NOTE: see https://docs.rs/tradestation/latest/tradestation/responses/market_data/enum.StreamBarsResp.html
            // for the different types of stream bar events.
            println!("Stream Bar Event: {stream_event:?}");

            // Stop streaming after 3rd heartbeat
            if let StreamBarsResp::Heartbeat(hb) = stream_event
                && hb.heartbeat >= 3
            {
                return Err(Error::StopStream);
            }

            Ok(())
        })
        .await?;

    Ok(())
}
