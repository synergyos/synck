use serde_json::Value;

use super::MutationPolicy;

pub const ITEM_TYPE: &str = "CHAT";

/// The most people a ROOM's or an AGENT chat's `participants` holds
/// (format.md, CHAT).
pub const MAX_PARTICIPANTS: usize = 1000;

/// Check the settings keys a chat's map may hold (format.md, CHAT settings).
/// The same keys in an AI message's `revision` record what its turn used.
/// Only types are checked: which providers, models and skills exist, and what
/// `access` grants, is the host's policy.
pub fn check_settings(map: &Value) -> Result<(), String> {
    if let Some(mode) = map.get("approval_mode")
        && !matches!(mode.as_str(), Some("ASK_FIRST" | "AUTO"))
    {
        return Err("approval_mode must be ASK_FIRST or AUTO".into());
    }
    for key in ["provider", "model", "reasoning_effort"] {
        if map.get(key).is_some_and(|value| !value.is_string()) {
            return Err(format!("{key} must be a string"));
        }
    }
    if map.get("skills").is_some_and(|skills| {
        !skills
            .as_array()
            .is_some_and(|s| s.iter().all(Value::is_string))
    }) {
        return Err("skills must be an array of strings".into());
    }
    check_access(map)
}

/// `access` on a chat's or a FOLDER's map is an object; its inside is policy.
pub fn check_access(map: &Value) -> Result<(), String> {
    if map.get("access").is_some_and(|access| !access.is_object()) {
        return Err("access must be an object".into());
    }
    Ok(())
}

/// Check the `revision` of a message's map: the settings its turn used, token
/// usage and an optional short visible reasoning summary.
pub fn check_message_revision(meta: &Value) -> Result<(), String> {
    let Some(revision) = meta.get("revision") else {
        return Ok(());
    };
    if !revision.is_object() {
        return Err("message revision must be an object".into());
    }
    check_settings(revision)?;
    for key in ["input_tokens", "output_tokens", "reasoning_tokens"] {
        if revision.get(key).is_some_and(|count| !count.is_u64()) {
            return Err(format!("{key} must be a non-negative integer"));
        }
    }
    if revision
        .get("reasoning_summary")
        .is_some_and(|summary| !summary.is_string())
    {
        return Err("reasoning_summary must be a string".into());
    }
    Ok(())
}

/// Check a TOOL_CALL's map (format.md, CHAT tool calls) and return its state.
pub fn tool_call_state(meta: &Value) -> Result<&str, String> {
    if !meta.is_object() {
        return Err("tool call meta must be an object".into());
    }
    for key in ["ai_run_id", "tool", "where"] {
        if !meta
            .get(key)
            .and_then(Value::as_str)
            .is_some_and(|value| !value.is_empty())
        {
            return Err(format!("tool call {key} must be a nonempty string"));
        }
    }
    if !matches!(
        meta.get("kind").and_then(Value::as_str),
        Some("READ" | "WRITE")
    ) {
        return Err("tool call kind must be READ or WRITE".into());
    }
    let state = meta
        .get("state")
        .and_then(Value::as_str)
        .filter(|state| {
            matches!(
                *state,
                "RUNNING" | "WAITING" | "APPROVED" | "REFUSED" | "COMPLETED" | "FAILED"
            )
        })
        .ok_or(
            "tool call state must be RUNNING, WAITING, APPROVED, REFUSED, COMPLETED or FAILED",
        )?;
    for key in ["error_code", "error_message"] {
        match meta.get(key) {
            None => {}
            Some(Value::String(_)) if state == "FAILED" => {}
            Some(_) => return Err(format!("{key} is a string on a FAILED tool call only")),
        }
    }
    if meta.get("duration_ms").is_some_and(|ms| !ms.is_u64()) {
        return Err("duration_ms must be a non-negative integer".into());
    }
    Ok(state)
}

pub fn event_policy(event_type: &str) -> Option<MutationPolicy> {
    let rest = event_type.strip_prefix("CHAT::")?;

    if !rest.contains("::") {
        return match rest {
            "CREATE"
            | "SET_TITLE"
            | "SET_LINK"
            | "SET_METADATA"
            | "SET_PROFILE"
            | "ADD_ASSISTANT"
            | "REMOVE_ASSISTANT"
            | "UPSERT_USER_PARTICIPANT"
            | "REMOVE_USER_PARTICIPANT"
            | "FEDERATE"
            | "TRASH"
            | "RESTORE"
            | "TOMBSTONE" => Some(MutationPolicy::Optimistic),
            _ => None,
        };
    }

    match event_type {
        "CHAT::MESSAGE::CREATE" => Some(MutationPolicy::Append),
        "CHAT::MESSAGE::SET_CONTENT" => Some(MutationPolicy::Optimistic),
        "CHAT::MESSAGE::TRASH" => Some(MutationPolicy::Optimistic),
        "CHAT::MESSAGE::RESTORE" => Some(MutationPolicy::Optimistic),
        "CHAT::MESSAGE::TOMBSTONE" => Some(MutationPolicy::Append),
        "CHAT::MESSAGE.REACTION::CREATE" => Some(MutationPolicy::Optimistic),
        "CHAT::MESSAGE.REACTION::SET_CONTENT" => Some(MutationPolicy::Optimistic),
        "CHAT::MESSAGE.REACTION::TRASH" => Some(MutationPolicy::Optimistic),
        "CHAT::MESSAGE.REACTION::RESTORE" => Some(MutationPolicy::Optimistic),
        "CHAT::MESSAGE.REACTION::TOMBSTONE" => Some(MutationPolicy::Append),
        "CHAT::MESSAGE.ATTACHMENT::CREATE" => Some(MutationPolicy::Append),
        "CHAT::MESSAGE.ATTACHMENT::SET_METADATA" => Some(MutationPolicy::Optimistic),
        "CHAT::MESSAGE.ATTACHMENT::SET_CONTENT" => Some(MutationPolicy::Optimistic),
        "CHAT::MESSAGE.ATTACHMENT::TRASH" => Some(MutationPolicy::Optimistic),
        "CHAT::MESSAGE.ATTACHMENT::RESTORE" => Some(MutationPolicy::Optimistic),
        "CHAT::MESSAGE.ATTACHMENT::TOMBSTONE" => Some(MutationPolicy::Append),
        "CHAT::MESSAGE.FILE_REF::CREATE" => Some(MutationPolicy::Optimistic),
        "CHAT::MESSAGE.FILE_REF::SET_METADATA" => Some(MutationPolicy::Optimistic),
        "CHAT::MESSAGE.FILE_REF::TRASH" => Some(MutationPolicy::Optimistic),
        "CHAT::MESSAGE.FILE_REF::RESTORE" => Some(MutationPolicy::Optimistic),
        "CHAT::MESSAGE.FILE_REF::TOMBSTONE" => Some(MutationPolicy::Append),
        "CHAT::FILE::CREATE" => Some(MutationPolicy::Optimistic),
        "CHAT::FILE::SET_METADATA" => Some(MutationPolicy::Optimistic),
        "CHAT::FILE::SET_CONTENT" => Some(MutationPolicy::Optimistic),
        "CHAT::FILE::TRASH" => Some(MutationPolicy::Optimistic),
        "CHAT::FILE::RESTORE" => Some(MutationPolicy::Optimistic),
        "CHAT::FILE::TOMBSTONE" => Some(MutationPolicy::Append),
        "CHAT::FILE_FOLDER::CREATE" => Some(MutationPolicy::Optimistic),
        "CHAT::FILE_FOLDER::SET_METADATA" => Some(MutationPolicy::Optimistic),
        "CHAT::FILE_FOLDER::TRASH" => Some(MutationPolicy::Optimistic),
        "CHAT::FILE_FOLDER::RESTORE" => Some(MutationPolicy::Optimistic),
        "CHAT::FILE_FOLDER::TOMBSTONE" => Some(MutationPolicy::Append),
        "CHAT::TOOL_CALL::CREATE" => Some(MutationPolicy::Append),
        "CHAT::TOOL_CALL::SET_METADATA" => Some(MutationPolicy::Optimistic),
        "CHAT::TOOL_CALL::SET_CONTENT" => Some(MutationPolicy::Optimistic),
        "CHAT::TOOL_CALL::TRASH" => Some(MutationPolicy::Optimistic),
        "CHAT::TOOL_CALL::RESTORE" => Some(MutationPolicy::Optimistic),
        "CHAT::TOOL_CALL::TOMBSTONE" => Some(MutationPolicy::Append),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chat_message_and_attachment_create_use_append_policy() {
        for event in [
            "CHAT::MESSAGE::CREATE",
            "CHAT::MESSAGE.ATTACHMENT::CREATE",
            "CHAT::TOOL_CALL::CREATE",
        ] {
            assert_eq!(event_policy(event), Some(MutationPolicy::Append));
        }
    }

    #[test]
    fn chat_message_edit_stays_optimistic() {
        assert_eq!(
            event_policy("CHAT::MESSAGE::SET_CONTENT"),
            Some(MutationPolicy::Optimistic)
        );
    }

    #[test]
    fn chat_file_folder_events_are_chat_events() {
        assert_eq!(
            event_policy("CHAT::FILE_FOLDER::CREATE"),
            Some(MutationPolicy::Optimistic)
        );
        assert_eq!(
            event_policy("CHAT::FILE_FOLDER::SET_METADATA"),
            Some(MutationPolicy::Optimistic)
        );
        assert_eq!(
            event_policy("CHAT::FILE_FOLDER::TRASH"),
            Some(MutationPolicy::Optimistic)
        );
        assert_eq!(
            event_policy("CHAT::FILE_FOLDER::TOMBSTONE"),
            Some(MutationPolicy::Append)
        );
    }

    #[test]
    fn chat_file_events_are_chat_events() {
        assert_eq!(
            event_policy("CHAT::FILE::CREATE"),
            Some(MutationPolicy::Optimistic)
        );
        assert_eq!(
            event_policy("CHAT::FILE::SET_METADATA"),
            Some(MutationPolicy::Optimistic)
        );
        assert_eq!(
            event_policy("CHAT::FILE::SET_CONTENT"),
            Some(MutationPolicy::Optimistic)
        );
        assert_eq!(
            event_policy("CHAT::FILE::TRASH"),
            Some(MutationPolicy::Optimistic)
        );
        assert_eq!(
            event_policy("CHAT::FILE::TOMBSTONE"),
            Some(MutationPolicy::Append)
        );
    }

    #[test]
    fn chat_message_file_ref_events_are_chat_events() {
        assert_eq!(
            event_policy("CHAT::MESSAGE.FILE_REF::CREATE"),
            Some(MutationPolicy::Optimistic)
        );
        assert_eq!(
            event_policy("CHAT::MESSAGE.FILE_REF::SET_METADATA"),
            Some(MutationPolicy::Optimistic)
        );
        assert_eq!(
            event_policy("CHAT::MESSAGE.FILE_REF::TRASH"),
            Some(MutationPolicy::Optimistic)
        );
        assert_eq!(
            event_policy("CHAT::MESSAGE.FILE_REF::TOMBSTONE"),
            Some(MutationPolicy::Append)
        );
    }
}
