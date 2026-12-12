use std::sync::Arc;
use std::time::Duration;

use teloxide::prelude::*;
use teloxide::types::{ChatMemberKind, ChatMemberUpdated};
use tracing::{Instrument, info, warn};

use crate::bot::telegram::{chat_type_str, is_forum_chat};
use crate::bot::{AppBot, AppState};
use crate::db::archive;
use crate::db::nofuck;
use crate::error::AppResult;
use crate::observability::{HandlerKind, UpdateKind, record_span_error};

fn classify_bot_membership(kind: &ChatMemberKind) -> (&'static str, bool) {
    match kind {
        ChatMemberKind::Owner(_) | ChatMemberKind::Administrator(_) => ("administrator", true),
        ChatMemberKind::Member(_) => ("member", false),
        ChatMemberKind::Restricted(restricted) if restricted.is_member => ("restricted", false),
        ChatMemberKind::Restricted(_) | ChatMemberKind::Left => ("left", false),
        ChatMemberKind::Banned(_) => ("kicked", false),
    }
}

fn is_inactive_bot_status(status: &str) -> bool {
    matches!(status, "left" | "kicked")
}

fn invalidate_chat_caches(state: &AppState, chat_id: i64) {
    state.known_chats.invalidate(&chat_id);
    state.rep_triggers.invalidate(&chat_id);
    state.chat_cooldowns.invalidate(&chat_id);
    state.rating_enabled.invalidate(&chat_id);
    state.gif_enabled.invalidate(&chat_id);
    state.toxic_holders.invalidate(&chat_id);
    state.chat_ranks.invalidate(&chat_id);
}

fn chat_pack_lock(state: &AppState, chat_id: i64) -> Arc<tokio::sync::Mutex<()>> {
    state
        .pack_locks
        .entry(chat_id)
        .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
        .clone()
}

#[derive(Clone)]
pub struct PendingBotMembership {
    seq: u64,
    update: ChatMemberUpdated,
    reload_nofuck: bool,
}

async fn persist_bot_membership(state: &AppState, pending: &PendingBotMembership) -> AppResult<()> {
    let chat = &pending.update.chat;
    let chat_id = chat.id.0;
    let (old_status, _) = classify_bot_membership(&pending.update.old_chat_member.kind);
    let (new_status, bot_is_admin) = classify_bot_membership(&pending.update.new_chat_member.kind);
    if is_inactive_bot_status(new_status) {
        invalidate_chat_caches(state, chat_id);
        state.active_nofuck.retain(|(id, _)| *id != chat_id);
    }
    let pool = state.db.pool();
    let updated = archive::update_bot_chat_membership(
        pool,
        chat_id,
        chat_type_str(chat),
        chat.title(),
        chat.username(),
        is_forum_chat(chat),
        new_status,
        bot_is_admin,
    )
    .await?;

    state.known_chats.invalidate(&chat_id);
    if updated && pending.reload_nofuck {
        for pair in nofuck::load_active_participants_for_chat(pool, chat_id).await? {
            state.active_nofuck.insert(pair);
        }
    }
    state
        .pending_bot_memberships
        .remove_if(&chat_id, |_, entry| entry.seq == pending.seq);
    if updated {
        info!(
            target: super::LOG_TARGET,
            chat_id,
            old_status, new_status, bot_is_admin, "bot chat membership updated"
        );
    }
    Ok(())
}

pub async fn handle_my_chat_member(
    _bot: AppBot,
    update: ChatMemberUpdated,
    state: AppState,
) -> ResponseResult<()> {
    let seq = state.metrics.record_update(UpdateKind::MyChatMember);
    state.gif_cleanup.cancel_chat(update.chat.id);
    let span = super::update_span("my_chat_member", Some(&update.chat));
    process_my_chat_member(update, state, seq)
        .instrument(span)
        .await
}

async fn process_my_chat_member(
    update: ChatMemberUpdated,
    state: AppState,
    seq: u64,
) -> ResponseResult<()> {
    let chat_id = update.chat.id.0;
    let member_user_id = update.new_chat_member.user.id.0 as i64;
    if member_user_id != state.bot_user_id {
        warn!(
            target: super::LOG_TARGET,
            chat_id,
            member_user_id,
            bot_user_id = state.bot_user_id,
            "ignoring membership update for a different user"
        );
        return Ok(());
    }
    let (old_status, _) = classify_bot_membership(&update.old_chat_member.kind);
    let (new_status, _) = classify_bot_membership(&update.new_chat_member.kind);
    let inactive = is_inactive_bot_status(new_status);
    let reload_nofuck = !inactive
        && (is_inactive_bot_status(old_status)
            || state
                .pending_bot_memberships
                .get(&chat_id)
                .is_some_and(|pending| pending.reload_nofuck));
    let pending = PendingBotMembership {
        seq,
        update,
        reload_nofuck,
    };
    state.pending_bot_memberships.insert(chat_id, pending);
    let mut last_error = None;
    for delay in [Some(1), Some(2), Some(4), Some(8), None] {
        match retry_bot_membership_with_lock(&state, chat_id, Some(seq)).await {
            Ok(()) => return Ok(()),
            Err(err) => {
                warn!(
                    target: super::LOG_TARGET,
                    error = %err,
                    chat_id,
                    "error updating bot chat membership"
                );
                last_error = Some(err);
            }
        }
        let Some(delay) = delay.filter(|_| inactive) else {
            break;
        };
        tokio::select! {
            _ = state.shutdown.cancelled() => break,
            _ = tokio::time::sleep(Duration::from_secs(delay)) => {}
        }
    }
    if let Some(err) = last_error {
        record_span_error(&err);
        state
            .metrics
            .record_handler_error(HandlerKind::MyChatMember, &err);
    }
    Ok(())
}

async fn membership_deadline(
    state: &AppState,
    attempt: impl std::future::Future<Output = AppResult<()>>,
) -> AppResult<()> {
    tokio::select! {
        _ = state.shutdown.cancelled() => Err(anyhow::anyhow!("membership update interrupted by shutdown").into()),
        result = tokio::time::timeout(Duration::from_secs(10), attempt) => result.map_err(anyhow::Error::from)?,
    }
}

pub(super) async fn retry_bot_membership_with_lock(
    state: &AppState,
    chat_id: i64,
    seq: Option<u64>,
) -> AppResult<()> {
    membership_deadline(state, async {
        let lock = chat_pack_lock(state, chat_id);
        let _guard = lock.lock().await;
        retry_bot_membership(state, chat_id, seq).await
    })
    .await
}

// The caller holds the chat lock while reading and persisting the pending entry.
async fn retry_bot_membership(state: &AppState, chat_id: i64, seq: Option<u64>) -> AppResult<()> {
    let pending = state
        .pending_bot_memberships
        .get(&chat_id)
        .filter(|pending| seq.is_none_or(|seq| pending.seq == seq))
        .map(|pending| pending.value().clone());
    if let Some(pending) = pending {
        persist_bot_membership(state, &pending).await?;
    }
    Ok(())
}

pub(super) async fn handle_chat_migration(
    state: &AppState,
    old_chat_id: i64,
    new_chat_id: i64,
) -> AppResult<()> {
    if old_chat_id == new_chat_id {
        return Ok(());
    }
    state.gif_cleanup.cancel_chat(ChatId(old_chat_id));
    // Lock per-chat pack mutexes in deterministic order while migrating DB state
    let (id_a, id_b) = if old_chat_id < new_chat_id {
        (old_chat_id, new_chat_id)
    } else {
        (new_chat_id, old_chat_id)
    };
    let lock_a = chat_pack_lock(state, id_a);
    let lock_b = chat_pack_lock(state, id_b);
    let _ga = lock_a.lock().await;
    let _gb = lock_b.lock().await;

    membership_deadline(state, async {
        retry_bot_membership(state, old_chat_id, None).await?;
        retry_bot_membership(state, new_chat_id, None).await
    })
    .await?;
    let migrated = archive::migrate_chat_id(
        state.db.pool(),
        old_chat_id,
        new_chat_id,
        state.cfg.storage.gif_approval_score,
    )
    .await?;
    state.pending_bot_memberships.remove(&old_chat_id);
    if migrated {
        info!(
            target: super::LOG_TARGET,
            old_chat_id,
            new_chat_id, "migrated chat state after supergroup upgrade"
        );
    }

    // Evict/remap in-memory caches for both IDs so stale group metadata is never served
    for cid in [old_chat_id, new_chat_id] {
        invalidate_chat_caches(state, cid);
    }

    let remapped_users: Vec<i64> = state
        .active_nofuck
        .iter()
        .filter(|entry| entry.key().0 == old_chat_id)
        .map(|entry| entry.key().1)
        .collect();
    for uid in remapped_users {
        state.active_nofuck.remove(&(old_chat_id, uid));
        state.active_nofuck.insert((new_chat_id, uid));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{classify_bot_membership, is_inactive_bot_status};
    use serde_json::json;
    use teloxide::types::ChatMemberKind;

    #[test]
    fn classifies_bot_membership() {
        let restricted = json!({
            "status": "restricted", "until_date": 0, "is_member": true,
            "can_send_messages": true, "can_send_audios": false,
            "can_send_documents": false, "can_send_photos": false,
            "can_send_videos": false, "can_send_video_notes": false,
            "can_send_voice_notes": false, "can_send_other_messages": false,
            "can_add_web_page_previews": false, "can_change_info": false,
            "can_invite_users": false, "can_pin_messages": false,
            "can_manage_topics": false, "can_send_polls": false
        });
        let mut restricted_non_member = restricted.clone();
        restricted_non_member["is_member"] = json!(false);
        let cases = [
            (
                json!({"status": "creator", "is_anonymous": false}),
                ("administrator", true),
                false,
            ),
            (
                json!({
                    "status": "administrator", "is_anonymous": false, "can_be_edited": true,
                    "can_manage_chat": true, "can_change_info": true, "can_delete_messages": true,
                    "can_manage_video_chats": false, "can_invite_users": true,
                    "can_restrict_members": true, "can_promote_members": false
                }),
                ("administrator", true),
                false,
            ),
            (json!({"status": "member"}), ("member", false), false),
            (restricted, ("restricted", false), false),
            (restricted_non_member, ("left", false), true),
            (json!({"status": "left"}), ("left", false), true),
            (
                json!({"status": "kicked", "until_date": 0}),
                ("kicked", false),
                true,
            ),
        ];
        for (payload, expected, inactive) in cases {
            let kind: ChatMemberKind = serde_json::from_value(payload).unwrap();
            let membership = classify_bot_membership(&kind);
            assert_eq!(membership, expected);
            assert_eq!(is_inactive_bot_status(membership.0), inactive);
        }
    }
}
