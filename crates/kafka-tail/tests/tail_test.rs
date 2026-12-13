use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures::StreamExt;
use kafka_tail::{
    KafkaTail, MessageSource, StartOffset, TailConfig, TailError, TailMessage, TailOptions,
    stream_from_source,
};

struct MockSource {
    items: VecDeque<Result<Option<TailMessage>, TailError>>,
    delay: Option<Duration>,
    polls: Arc<AtomicUsize>,
}

impl MockSource {
    fn from_messages(messages: Vec<TailMessage>) -> Self {
        let items = messages.into_iter().map(|msg| Ok(Some(msg))).collect();
        Self {
            items,
            delay: None,
            polls: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn with_items(items: Vec<Result<Option<TailMessage>, TailError>>) -> Self {
        Self {
            items: items.into(),
            delay: None,
            polls: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn with_delay(mut self, delay: Duration) -> Self {
        self.delay = Some(delay);
        self
    }

    fn with_poll_counter(mut self, polls: Arc<AtomicUsize>) -> Self {
        self.polls = polls;
        self
    }
}

impl MessageSource for MockSource {
    async fn next_message(&mut self) -> Result<Option<TailMessage>, TailError> {
        self.polls.fetch_add(1, Ordering::SeqCst);
        if let Some(delay) = self.delay {
            tokio::time::sleep(delay).await;
        }
        match self.items.pop_front() {
            Some(item) => item,
            None => Ok(None),
        }
    }
}

fn sample_message(offset: i64, key: Option<&[u8]>, payload: Option<&[u8]>) -> TailMessage {
    TailMessage {
        topic: "events".to_string(),
        partition: 0,
        offset,
        timestamp_ms: Some(1_700_000_000_000 + offset),
        key: key.map(|bytes| bytes.to_vec()),
        payload: payload.map(|bytes| bytes.to_vec()),
        headers: vec![
            ("content-type".to_string(), Some(b"application/json".to_vec())),
            ("empty-header".to_string(), None),
        ],
    }
}

#[test]
fn constructor_modes_populate_expected_config() {
    let beginning = KafkaTail::from_beginning("broker-1:9092", "topic-a");
    assert_eq!(beginning.config().bootstrap_servers, "broker-1:9092");
    assert_eq!(beginning.config().topic, "topic-a");
    assert_eq!(beginning.config().start_offset, StartOffset::Beginning);
    assert!(!beginning.config().start_offset.is_committed());

    let from_offset = KafkaTail::from_offset("broker-1:9092", "topic-b", 2, 42);
    assert_eq!(
        from_offset.config().start_offset,
        StartOffset::Offset {
            partition: 2,
            offset: 42
        }
    );

    let committed = KafkaTail::from_committed("broker-1:9092", "topic-c", "group-1");
    assert_eq!(
        committed.config().start_offset,
        StartOffset::Committed {
            group_id: "group-1".to_string()
        }
    );
    assert!(committed.config().start_offset.is_committed());
    assert!(committed.config().options.auto_commit);

    let latest = KafkaTail::latest("broker-1:9092", "topic-d")
        .max_messages(10)
        .timeout(Duration::from_secs(3))
        .no_commit()
        .with_client_property("security.protocol", "SASL_SSL")
        .with_client_properties([("sasl.mechanism", "SCRAM-SHA-512")]);

    assert_eq!(latest.config().start_offset, StartOffset::Latest);
    assert_eq!(latest.config().options.max_messages, Some(10));
    assert_eq!(
        latest.config().options.timeout,
        Some(Duration::from_secs(3))
    );
    assert!(!latest.config().options.auto_commit);
    assert_eq!(
        latest
            .config()
            .options
            .extra_config
            .get("security.protocol")
            .map(String::as_str),
        Some("SASL_SSL")
    );
    assert_eq!(
        latest
            .config()
            .options
            .extra_config
            .get("sasl.mechanism")
            .map(String::as_str),
        Some("SCRAM-SHA-512")
    );
}

#[test]
fn config_validation_rejects_invalid_inputs() {
    let empty_brokers = TailConfig {
        bootstrap_servers: "   ".to_string(),
        topic: "events".to_string(),
        start_offset: StartOffset::Beginning,
        options: TailOptions::default(),
    };
    assert!(matches!(
        empty_brokers.validate(),
        Err(TailError::InvalidConfig(_))
    ));

    let empty_topic = TailConfig {
        bootstrap_servers: "localhost:9092".to_string(),
        topic: String::new(),
        start_offset: StartOffset::Latest,
        options: TailOptions::default(),
    };
    assert!(matches!(
        empty_topic.validate(),
        Err(TailError::InvalidConfig(_))
    ));

    let negative_offset = TailConfig {
        bootstrap_servers: "localhost:9092".to_string(),
        topic: "events".to_string(),
        start_offset: StartOffset::Offset {
            partition: 0,
            offset: -1,
        },
        options: TailOptions::default(),
    };
    assert!(matches!(
        negative_offset.validate(),
        Err(TailError::InvalidConfig(_))
    ));

    let negative_partition = TailConfig {
        bootstrap_servers: "localhost:9092".to_string(),
        topic: "events".to_string(),
        start_offset: StartOffset::Offset {
            partition: -1,
            offset: 0,
        },
        options: TailOptions::default(),
    };
    assert!(matches!(
        negative_partition.validate(),
        Err(TailError::InvalidConfig(_))
    ));

    let empty_group = TailConfig {
        bootstrap_servers: "localhost:9092".to_string(),
        topic: "events".to_string(),
        start_offset: StartOffset::Committed {
            group_id: "  ".to_string(),
        },
        options: TailOptions::default(),
    };
    assert!(matches!(
        empty_group.validate(),
        Err(TailError::InvalidConfig(_))
    ));
}

#[tokio::test]
async fn stream_rejects_invalid_config_before_connecting() {
    let err = match KafkaTail::from_beginning("", "events").stream().await {
        Ok(_) => panic!("expected invalid config error"),
        Err(err) => err,
    };
    assert!(matches!(err, TailError::InvalidConfig(_)));
}

#[tokio::test]
async fn stream_from_source_respects_max_messages_and_preserves_fields() {
    let polls = Arc::new(AtomicUsize::new(0));
    let messages = vec![
        sample_message(0, Some(b"k0"), Some(b"v0")),
        sample_message(1, Some(b"k1"), Some(b"v1")),
        sample_message(2, Some(b"k2"), Some(b"v2")),
    ];
    let source = MockSource::from_messages(messages).with_poll_counter(Arc::clone(&polls));

    let stream = stream_from_source(source, Some(2), None);
    let collected: Vec<TailMessage> = stream
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()
        .expect("mock stream should not error");

    assert_eq!(collected.len(), 2);
    assert_eq!(polls.load(Ordering::SeqCst), 2);
    assert_eq!(collected[0].offset, 0);
    assert_eq!(collected[0].key_utf8().as_deref(), Some("k0"));
    assert_eq!(collected[0].payload_utf8().as_deref(), Some("v0"));
    assert_eq!(
        collected[0].headers,
        vec![
            ("content-type".to_string(), Some(b"application/json".to_vec())),
            ("empty-header".to_string(), None),
        ]
    );
    assert_eq!(collected[1].offset, 1);
}

#[tokio::test]
async fn stream_from_source_zero_limit_never_polls_source() {
    let polls = Arc::new(AtomicUsize::new(0));
    let source = MockSource::from_messages(vec![sample_message(0, None, Some(b"v0"))])
        .with_poll_counter(Arc::clone(&polls));

    let items: Vec<_> = stream_from_source(source, Some(0), None).collect().await;
    assert!(items.is_empty());
    assert_eq!(polls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn stream_from_source_empty_yields_empty_vec() {
    let source = MockSource::from_messages(Vec::new());
    let items: Vec<_> = stream_from_source(source, None, None).collect().await;
    assert!(items.is_empty());
}

#[tokio::test]
async fn stream_from_source_times_out_when_idle() {
    let source = MockSource::from_messages(vec![sample_message(0, None, Some(b"slow"))])
        .with_delay(Duration::from_millis(200));

    let items: Vec<_> = stream_from_source(source, None, Some(Duration::from_millis(20)))
        .collect()
        .await;

    assert_eq!(items.len(), 1);
    assert!(matches!(items[0], Err(TailError::Timeout)));
}

#[tokio::test]
async fn stream_from_source_terminates_after_source_error() {
    let source = MockSource::with_items(vec![
        Ok(Some(sample_message(0, None, Some(b"ok")))),
        Err(TailError::TopicNotFound("missing".to_string())),
        Ok(Some(sample_message(1, None, Some(b"unreachable")))),
    ]);

    let items: Vec<_> = stream_from_source(source, None, None).collect().await;
    assert_eq!(items.len(), 2);
    assert!(items[0].is_ok());
    assert!(matches!(items[1], Err(TailError::TopicNotFound(_))));
}

#[test]
fn tail_message_utf8_decodes_lossy_and_missing_values() {
    let msg = TailMessage {
        topic: "t".to_string(),
        partition: 0,
        offset: 0,
        timestamp_ms: None,
        key: Some(vec![0xff, b'a']),
        payload: None,
        headers: Vec::new(),
    };
    assert_eq!(msg.key_utf8().as_deref(), Some("\u{FFFD}a"));
    assert_eq!(msg.payload_utf8(), None);
}

#[tokio::test]
#[ignore = "requires a live Kafka broker configured via KAFKA_TEST_BROKERS"]
async fn live_broker_smoke_test() {
    let brokers = std::env::var("KAFKA_TEST_BROKERS")
        .expect("KAFKA_TEST_BROKERS must be set when running ignored live broker test");
    let topic = std::env::var("KAFKA_TEST_TOPIC").unwrap_or_else(|_| "kafka-tail-test".to_string());

    let result = KafkaTail::from_beginning(brokers, topic)
        .max_messages(10)
        .timeout(Duration::from_secs(2))
        .collect()
        .await;

    match result {
        Ok(messages) => assert!(messages.len() <= 10),
        Err(TailError::Timeout) => {}
        Err(err) => panic!("unexpected live broker error: {err}"),
    }
}
