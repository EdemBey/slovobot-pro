use std::sync::Arc;
use std::time::Duration;

use teloxide::prelude::*;
use teloxide::types::MessageId;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, broadcast};

use super::{AppBot, AppState, telegram::is_chat_admin};

#[derive(Clone, Copy)]
enum Activity {
    Keep(ChatId, MessageId),
    CancelChat(ChatId),
    CancelAll,
}

#[derive(Clone)]
pub struct GifCleanup {
    events: broadcast::Sender<Activity>,
    slots: Arc<Semaphore>,
}

impl Default for GifCleanup {
    fn default() -> Self {
        Self {
            events: broadcast::Sender::new(4096),
            slots: Arc::new(Semaphore::new(256)),
        }
    }
}

impl GifCleanup {
    pub(crate) fn keep(&self, chat: ChatId, message: MessageId) {
        let _ = self.events.send(Activity::Keep(chat, message));
    }

    pub(crate) fn cancel_chat(&self, chat: ChatId) {
        let _ = self.events.send(Activity::CancelChat(chat));
    }

    pub fn cancel_all(&self) {
        let _ = self.events.send(Activity::CancelAll);
    }

    pub(crate) async fn begin(
        &self,
        bot: &AppBot,
        state: &AppState,
        chat: ChatId,
        count: usize,
    ) -> Option<GifBatch> {
        let seconds = state.cfg.telegram.gif_batch_cleanup_secs;
        if seconds == 0 || count < 2 {
            return None;
        }
        let permit = self.slots.clone().try_acquire_owned().ok()?;
        // Subscribe before the first send. A reply can arrive before sendAnimation returns.
        let events = self.events.subscribe();
        let user = UserId(state.bot_user_id as u64);
        // Telegram only delivers reaction updates to administrators.
        if !is_chat_admin(bot, &state.metrics, chat, user).await {
            return None;
        }
        Some(GifBatch {
            chat,
            user,
            events,
            delay: Duration::from_secs(seconds),
            sent: Vec::with_capacity(count),
            permit,
        })
    }
}

pub(crate) struct GifBatch {
    chat: ChatId,
    user: UserId,
    delay: Duration,
    sent: Vec<MessageId>,
    events: broadcast::Receiver<Activity>,
    permit: OwnedSemaphorePermit,
}

impl GifBatch {
    pub(crate) fn record(&mut self, msg: &Message) {
        if msg.chat.id == self.chat
            && msg.id.0 > 0
            && msg.animation().is_some()
            && msg.from.as_ref().is_some_and(|from| from.id == self.user)
        {
            self.sent.push(msg.id);
        }
    }

    pub(crate) fn schedule(mut self, bot: AppBot, state: &AppState) {
        if self.sent.len() < 2 {
            return;
        }
        let shutdown = state.shutdown.clone();
        let metrics = Arc::clone(&state.metrics);
        state.tasks.spawn(async move {
            let _permit = self.permit;
            let timer = tokio::time::sleep(self.delay);
            tokio::pin!(timer);
            while !self.sent.is_empty() {
                // Drain replies before the timer. If we missed any events, keep the whole batch.
                let event = tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => return,
                    event = self.events.recv() => event,
                    _ = &mut timer => {
                        if self.events.is_empty() { break; }
                        continue;
                    }
                };
                match event {
                    Ok(Activity::Keep(chat, id)) if chat == self.chat => {
                        self.sent.retain(|m| *m != id)
                    }
                    Ok(Activity::CancelChat(chat)) if chat == self.chat => return,
                    Ok(Activity::CancelAll) | Err(_) => return,
                    Ok(_) => {}
                }
            }
            if !self.sent.is_empty()
                && !shutdown.is_cancelled()
                && let Err(err) = bot.delete_messages(self.chat, self.sent).await
            {
                metrics.record_telegram_error(&err);
                tracing::warn!(error = %err, "could not remove unused GIFs");
            }
        });
    }
}
