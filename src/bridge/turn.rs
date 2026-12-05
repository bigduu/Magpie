use std::time::Duration;

use tokio::sync::mpsc;

use super::BambooApi;
use crate::bamboo::{stream::StreamEvent, types::AgentEvent};

pub(crate) struct SubmittedTurn<'a> {
    pub api: &'a dyn BambooApi,
    pub session_id: &'a str,
    pub message_id: &'a str,
}

impl SubmittedTurn<'_> {
    pub async fn read(&self, terminal: bool) -> Option<String> {
        match self
            .api
            .turn_reply(self.session_id, self.message_id, terminal)
            .await
        {
            Ok(reply) => reply,
            Err(error) => {
                tracing::warn!(session_id = self.session_id, %error, "failed to read the submitted chat turn");
                None
            }
        }
    }
}

/// Tokens can arrive before Chat returns. Resolve the final answer from the
/// submitted message's history before the renderer publishes its terminal edit.
pub(crate) struct TurnEvents<'a> {
    rx: mpsc::Receiver<StreamEvent>,
    turn: Option<SubmittedTurn<'a>>,
    queued: bool,
    first: bool,
    reattach_delay: Duration,
}

impl From<mpsc::Receiver<StreamEvent>> for TurnEvents<'_> {
    fn from(rx: mpsc::Receiver<StreamEvent>) -> Self {
        Self {
            rx,
            turn: None,
            queued: false,
            first: false,
            reattach_delay: Duration::from_millis(250),
        }
    }
}

impl<'a> TurnEvents<'a> {
    pub fn watch(rx: mpsc::Receiver<StreamEvent>, turn: SubmittedTurn<'a>, queued: bool) -> Self {
        Self {
            turn: Some(turn),
            queued,
            first: true,
            ..rx.into()
        }
    }

    pub async fn recv(&mut self) -> Option<StreamEvent> {
        let Some(turn) = self.turn.as_ref() else {
            return self.rx.recv().await;
        };
        loop {
            // Most subscriptions immediately deliver an event. If the entire run
            // predated the subscription, the saved final is also sufficient.
            let first = std::mem::take(&mut self.first);
            let event = if first || self.queued {
                match tokio::time::timeout(self.reattach_delay, self.rx.recv()).await {
                    Ok(event) => event,
                    Err(_) => {
                        if let Some(answer) = turn.read(false).await {
                            return Some(StreamEvent::SavedReply(answer));
                        }
                        if self.queued {
                            // The prior owner's stream may have ended before
                            // this subscription. Its successor can finish and
                            // publish the exact reply without a live frame.
                            self.reattach_delay =
                                (self.reattach_delay * 2).min(Duration::from_secs(5));
                            continue;
                        }
                        self.rx.recv().await
                    }
                }
            } else {
                self.rx.recv().await
            };
            match event {
                // An existing owner may still be finishing another input. Only
                // publish text for the acknowledged input in this case.
                Some(StreamEvent::Agent(
                    AgentEvent::Token { .. } | AgentEvent::ToolStart { .. },
                )) if self.queued => continue,
                Some(
                    StreamEvent::Agent(AgentEvent::Complete { .. }) | StreamEvent::Terminal { .. },
                )
                | None => {
                    if let Some(answer) = turn.read(!self.queued).await {
                        return Some(StreamEvent::SavedReply(answer));
                    }
                    if self.queued && event.is_some() {
                        // A preceding run can close its channel before Chat's
                        // queued input has a reply. Do not report its result.
                        tokio::time::sleep(self.reattach_delay).await;
                        self.reattach_delay = (self.reattach_delay * 2).min(Duration::from_secs(5));
                        match turn.api.subscribe_session(turn.session_id).await {
                            Ok(rx) => {
                                self.rx = rx;
                                self.first = true;
                                continue;
                            }
                            Err(error) => {
                                return Some(StreamEvent::Agent(AgentEvent::Error {
                                    message: error.to_string(),
                                }))
                            }
                        }
                    }
                    // Complete is allowed to precede the final checkpoint.
                    for delay in [50, 150, 400] {
                        tokio::time::sleep(Duration::from_millis(delay)).await;
                        if let Some(answer) = turn.read(true).await {
                            return Some(StreamEvent::SavedReply(answer));
                        }
                    }
                    return event;
                }
                _ => return event,
            }
        }
    }
}
