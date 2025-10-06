use std::collections::HashMap;
use std::time::Duration;

use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::message::Message;
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::util::Timeout;

use serde::{Deserialize, Serialize};
use ta::indicators::RelativeStrengthIndex;
use ta::Next;

#[derive(Debug, Deserialize)]
struct TradeMessage {
    token: String,
    price_in_sol: f64,
}

#[derive(Debug, Serialize)]
struct RsiMessage {
    token: String,
    rsi: f64,
}

// Compute RSI over the slice of prices (length >= period)
fn calculate_rsi(prices: &[f64]) -> Option<f64> {
    let period = 14;
    if prices.len() < period {
        return None;
    }
    let mut rsi = RelativeStrengthIndex::new(period).ok()?;
    for &p in prices {
        let _ = rsi.next(p);
    }
    // The final call returns the current RSI
    Some(rsi.next(*prices.last().unwrap()))
}

async fn consume_and_process() {
    // Create Kafka consumer
    let consumer: StreamConsumer = ClientConfig::new()
        .set("group.id", "rsi_group")
        .set("bootstrap.servers", "localhost:19092")
        .create()
        .expect("Consumer creation failed");

    consumer
        .subscribe(&["trade-data"])
        .expect("Failed to subscribe to topic");

    // Create Kafka producer
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", "localhost:19092")
        .create()
        .expect("Producer creation failed");

    // Map token -> list of recent prices
    let mut token_prices: HashMap<String, Vec<f64>> = HashMap::new();

    loop {
        match consumer.recv().await {
            Ok(msg) => {
                // payload_view returns Option<Result<&str, Utf8Error>>
                if let Some(Ok(payload_str)) = msg.payload_view::<str>() {
                    // parse JSON
                    match serde_json::from_str::<TradeMessage>(payload_str) {
                        Ok(trade) => {
                            let prices = token_prices
                                .entry(trade.token.clone())
                                .or_insert_with(Vec::new);
                            prices.push(trade.price_in_sol);

                            if prices.len() > 14 {
                                // drop the oldest
                                prices.remove(0);
                            }

                            if prices.len() == 14 {
                                if let Some(rsi) = calculate_rsi(prices) {
                                    let rsi_msg = RsiMessage {
                                        token: trade.token.clone(),
                                        rsi,
                                    };
                                    println!("RSI ready to send: {:?}", rsi_msg);
                                    let rsi_payload = serde_json::to_string(&rsi_msg)
                                        .expect("Failed to serialize RSI message");

                                    // send to rsi-data topic
                                    let record = FutureRecord::to("rsi-data")
                                        .payload(&rsi_payload)
                                        .key(&trade.token);

                                    // use a timeout (e.g. 5 seconds) or Timeout::Never
                                    let send_future = producer.send(record, Timeout::After(Duration::from_secs(5)));

                                    // await delivery result
                                    match send_future.await {
                                        Ok(_delivery) => {
                                            // success or delivered
                                            // you can log delivery info
                                        }
                                        Err((err, _owned_record)) => {
                                            eprintln!("Error sending RSI record: {:?}", err);
                                        }
                                    }
                                }
                            }
                        }
                        Err(e) => {
                            eprintln!("JSON parse error: {}. Payload: {}", e, payload_str);
                        }
                    }
                } else {
                    // either no payload or invalid UTF-8
                }
            }
            Err(e) => {
                eprintln!("Error receiving message from consumer: {:?}", e);
            }
        }
    }
}

#[tokio::main]
async fn main() {
    consume_and_process().await;
}

