//! Fault-injected forwarding tests through the production scheduling path.

use super::*;
use crate::{
    attention::types::SourceKey,
    core::{ModuleInstanceId, ModuleSlotId, ProviderId},
    harness::{HarnessDelivery, HarnessError},
    mcp::harness_wire::HarnessProtocol,
};
use futures_util::future::BoxFuture;
use serenity::model::id::MessageId;
use std::{io, sync::Mutex as StdMutex};

#[derive(Default)]
struct SinkState {
    attempts: usize,
    accepted: Vec<MessageId>,
}

struct FailSecondSend(Arc<StdMutex<SinkState>>);

impl HarnessDelivery for FailSecondSend {
    fn attention_policy(&self) -> AttentionPolicy {
        AttentionPolicy::Direct
    }

    fn deliver<'a>(&'a self, value: &'a Value) -> BoxFuture<'a, Result<(), HarnessError>> {
        Box::pin(async move {
            let mut state = self.0.lock().unwrap();
            state.attempts += 1;
            if state.attempts == 2 {
                return Err(HarnessError::source(io::Error::other(
                    "injected second-send failure",
                )));
            }
            state.accepted.push(
                value["params"]["meta"]["message_id"]
                    .as_str()
                    .unwrap()
                    .parse()
                    .unwrap(),
            );
            Ok(())
        })
    }

    fn invalidate_attention(&self, _source: SourceKey) -> BoxFuture<'_, Result<(), HarnessError>> {
        Box::pin(async { Ok(()) })
    }
}

impl HarnessProtocol for FailSecondSend {
    fn capabilities(&self) -> Value {
        json!({})
    }
    fn tools(&self) -> Vec<Value> {
        Vec::new()
    }
    fn resident_control(&self) -> bool {
        false
    }
    fn permission_relay(&self) -> bool {
        false
    }
    fn call<'a>(
        &'a self,
        _name: &'a str,
        _args: &'a Value,
    ) -> BoxFuture<'a, Option<Result<Value, HarnessError>>> {
        Box::pin(async { None })
    }
}

fn sink() -> (HarnessConnection, Arc<StdMutex<SinkState>>) {
    let state = Arc::new(StdMutex::new(SinkState::default()));
    let connection = HarnessConnection::from_adapter(
        FailSecondSend(state.clone()),
        ProtocolOutput::new(tokio::io::sink()),
    );
    (connection, state)
}

fn evidence(id: MessageId) -> NotificationEvent {
    let NotificationEvent::Message(mut message) = super::tests::evidence_message_event(0) else {
        panic!("message fixture");
    };
    message.message_id = id;
    NotificationEvent::Message(message)
}

fn ids(events: &[NotificationEvent]) -> Vec<MessageId> {
    events
        .iter()
        .map(|event| match event {
            NotificationEvent::Message(message) => message.message_id,
            NotificationEvent::Reaction { .. }
            | NotificationEvent::MessageEdit { .. }
            | NotificationEvent::MessageDelete { .. }
            | NotificationEvent::PermissionResponse { .. }
            | NotificationEvent::Trace { .. }
            | NotificationEvent::ConfigError { .. }
            | NotificationEvent::Coordination(_) => panic!("message fixture"),
        })
        .collect()
}

#[tokio::test]
async fn failed_fifo_send_retains_failed_event_and_unattempted_tail_for_retry() {
    let (sink, state) = sink();
    let mut buffer = DeliveryBuffer::new(ModuleInstanceId::new(
        ProviderId::new("discord").unwrap(),
        ModuleSlotId::new("primary").unwrap(),
    ));
    let outcome = deliver_flushed(
        &sink,
        vec![
            evidence(MessageId::new(1)),
            evidence(MessageId::new(2)),
            evidence(MessageId::new(3)),
        ],
        None,
        true,
    )
    .await;
    assert!(outcome.error.is_some());
    assert_eq!(
        ids(&outcome.undelivered),
        [MessageId::new(2), MessageId::new(3)]
    );
    assert_eq!(state.lock().unwrap().accepted, [MessageId::new(1)]);
    buffer.requeue(outcome.undelivered);
    deliver_flushed(&sink, buffer.flush_all(), None, true)
        .await
        .into_result()
        .unwrap();
    assert_eq!(
        state.lock().unwrap().accepted,
        [MessageId::new(1), MessageId::new(2), MessageId::new(3)]
    );
    assert!(buffer.flush_all().is_empty());
}
