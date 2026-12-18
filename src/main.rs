use clap::{Arg, ArgMatches, Command};
use config::{Config, ConfigError};
use immutable_json::api::Value;
use immutable_json::object::Object;
use immutable_json::serde::to_value;
use jiff::{Timestamp, Unit};
use log::error;
use rdkafka::ClientConfig;
use rdkafka::error::KafkaError;
use rdkafka::producer::{FutureProducer, FutureRecord};
use std::collections::HashMap;
use std::env;
use std::time::Duration;
use thiserror::Error;
use uuid::Uuid;

const CONFIG_FILE: &str = "CONFIG_FILE";
const DEFAULT_CONFIG_FILE: &str = "conf/application";
const ID: &str = "_id";
const KAFKA: &str = "kafka";
const TIME: &str = "time";
const TOPIC: &str = "topic";
const VERSION: &str = "1.0.3";

#[derive(Error, Debug)]
enum TickerError {
    #[error("Config error: {0}")]
    Config(#[from] ConfigError),
    #[error("jiff error: {0}")]
    Jiff(#[from] jiff::Error),
    #[error("Kafka error: {0}")]
    Kafka(#[from] KafkaError),
    #[error("{0}")]
    Topic(String),
}

fn args() -> ArgMatches {
    Command::new("Kafka Ticker")
        .version(VERSION)
        .about("Publishes a ticker message rounded to the minute")
        .arg(Arg::new("config").short('c').long("config").help(
            "The Kafka configuration file.\nIf not present, the env var CONFIG_FILE will \
                be tried and then conf/application.",
        ))
        .arg(Arg::new("topic").short('t').long("topic").help(
            "The destination topic.\nIf not present, the configuration entry \"topic\" will \
                be tried.",
        ))
        .get_matches()
}

fn config(filename: Option<&String>) -> Result<Config, ConfigError> {
    Config::builder()
        .add_source(config::File::with_name(&config_filename(filename)))
        .build()
}

fn config_filename(filename: Option<&String>) -> String {
    match filename {
        Some(v) => v.clone(),
        None => match env::var_os(CONFIG_FILE) {
            Some(v) => v
                .to_str()
                .map_or(DEFAULT_CONFIG_FILE.to_string(), |s| s.to_string()),
            None => DEFAULT_CONFIG_FILE.to_string(),
        },
    }
}

fn kafka_config(config: &Config) -> Result<ClientConfig, TickerError> {
    let mut client_config = ClientConfig::new();
    let map = config.get::<HashMap<String, String>>(KAFKA)?;

    Ok(map
        .iter()
        .fold(&mut client_config, |c, (k, v)| c.set(k, v))
        .clone())
}

#[tokio::main]
async fn main() {
    env_logger::init();

    match send_to_kafka(&args()).await {
        Ok(_) => (),
        Err(e) => {
            error!("Error: {}", e);
        }
    }
}

fn message(id: &str) -> Result<String, TickerError> {
    Ok(to_value(&Value::Object(
        Object::new()
            .add_string(ID, id)
            .add_string(TIME, &minute()?),
    ))
    .unwrap()
    .to_string())
}

fn minute() -> Result<String, TickerError> {
    Ok(Timestamp::now().round(Unit::Minute)?.to_string())
}

async fn send_to_kafka(matches: &ArgMatches) -> Result<(), TickerError> {
    let config = config(matches.get_one::<String>("config"))?;
    let producer: FutureProducer = kafka_config(&config)?.create()?;
    let id = Uuid::new_v4().to_string();

    match producer
        .send(
            FutureRecord::to(&topic(matches, &config)?)
                .payload(&message(&id)?)
                .key(&id),
            Duration::from_secs(0),
        )
        .await
    {
        Ok(_) => Ok(()),
        Err((e, _)) => Err(TickerError::from(e)),
    }
}

fn topic(matches: &ArgMatches, config: &Config) -> Result<String, TickerError> {
    matches
        .get_one::<String>(TOPIC)
        .cloned()
        .or_else(|| config.get_string(TOPIC).ok())
        .ok_or(TickerError::Topic("no topic".to_string()))
}
