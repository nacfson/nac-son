use nacson_proto::ShelfBucket;

pub fn compute_shelf_bucket(
    pinned: bool,
    needs_gate: bool,
    unread_result: bool,
    failed: bool,
    has_active_run: bool,
    snoozed: bool,
) -> ShelfBucket {
    if needs_gate || unread_result || failed {
        ShelfBucket::ActiveNeedsAttention
    } else if pinned {
        ShelfBucket::Pinned
    } else if has_active_run {
        ShelfBucket::Working
    } else if snoozed {
        ShelfBucket::Snoozed
    } else {
        ShelfBucket::Settled
    }
}

pub fn select_group_responder(
    participants: &[String],
    lead_bot: &str,
    explicit_mentions: &[String],
    consecutive_bot_turns: u8,
    max_bot_turns: u8,
) -> Option<String> {
    if consecutive_bot_turns >= max_bot_turns || participants.is_empty() {
        return None;
    }

    for mention in explicit_mentions {
        let handle = mention.strip_prefix('@').unwrap_or(mention);
        if let Some(matched) = participants.iter().find(|p| p.as_str() == handle) {
            return Some(matched.clone());
        }
    }

    if let Some(lead) = participants.iter().find(|p| p.as_str() == lead_bot) {
        Some(lead.clone())
    } else {
        Some(participants[0].clone())
    }
}

pub fn extract_mentions(text: &str) -> Vec<String> {
    let mut mentions = Vec::new();
    let mut chars = text.char_indices().peekable();
    let mut prev: Option<char> = None;

    while let Some((idx, ch)) = chars.next() {
        if ch == '@' && !prev.is_some_and(is_mention_prefix_blocker) {
            let start = idx + ch.len_utf8();
            let mut end = start;
            while let Some(&(next_idx, next_ch)) = chars.peek() {
                if is_mention_char(next_ch) {
                    end = next_idx + next_ch.len_utf8();
                    prev = Some(next_ch);
                    chars.next();
                } else {
                    break;
                }
            }
            let handle = text[start..end].trim_end_matches('.');
            if !handle.is_empty() && !mentions.iter().any(|existing: &String| existing == handle) {
                mentions.push(handle.to_owned());
            }
            if end == start {
                prev = Some('@');
            }
        } else {
            prev = Some(ch);
        }
    }

    mentions
}

fn is_mention_prefix_blocker(ch: char) -> bool {
    ch.is_alphanumeric() || matches!(ch, '_' | '-' | '.' | '/')
}

fn is_mention_char(ch: char) -> bool {
    ch.is_alphanumeric() || matches!(ch, '_' | '-' | '/' | '.')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compute_shelf_bucket_prioritizes_attention_over_pinned_working_and_snoozed() {
        assert_eq!(
            compute_shelf_bucket(true, true, false, false, true, true),
            ShelfBucket::ActiveNeedsAttention
        );
        assert_eq!(
            compute_shelf_bucket(true, false, true, false, true, true),
            ShelfBucket::ActiveNeedsAttention
        );
        assert_eq!(
            compute_shelf_bucket(true, false, false, true, true, true),
            ShelfBucket::ActiveNeedsAttention
        );
        assert_eq!(
            compute_shelf_bucket(true, false, false, false, true, true),
            ShelfBucket::Pinned
        );
        assert_eq!(
            compute_shelf_bucket(false, false, false, false, true, true),
            ShelfBucket::Working
        );
        assert_eq!(
            compute_shelf_bucket(false, false, false, false, false, true),
            ShelfBucket::Snoozed
        );
        assert_eq!(
            compute_shelf_bucket(false, false, false, false, false, false),
            ShelfBucket::Settled
        );
    }

    #[test]
    fn select_group_responder_respects_mentions_lead_fallback_and_loop_guard() {
        let participants = vec!["poteto".to_owned(), "pr-bot".to_owned()];

        assert_eq!(
            select_group_responder(
                &participants,
                "poteto",
                &["@unknown".to_owned(), "@pr-bot".to_owned()],
                0,
                4,
            ),
            Some("pr-bot".to_owned())
        );
        assert_eq!(
            select_group_responder(&participants, "poteto", &["pr-bot".to_owned()], 3, 4),
            Some("pr-bot".to_owned())
        );
        assert_eq!(
            select_group_responder(&participants, "poteto", &["@stranger".to_owned()], 1, 4),
            Some("poteto".to_owned())
        );
        assert_eq!(
            select_group_responder(&participants, "missing", &[], 0, 4),
            Some("poteto".to_owned())
        );
        assert_eq!(
            select_group_responder(&participants, "poteto", &["@pr-bot".to_owned()], 4, 4),
            None
        );
        assert_eq!(
            select_group_responder(&participants, "poteto", &[], 5, 4),
            None
        );
        assert_eq!(
            select_group_responder(&participants, "poteto", &[], 0, 0),
            None
        );
        assert_eq!(select_group_responder(&[], "poteto", &[], 0, 4), None);
    }

    #[test]
    fn extract_mentions_handles_punctuation_dedup_and_skips_emails() {
        let mentions = extract_mentions(
            "@poteto check @feat/lock, @wt-1; release @v1.2. Ignore user@example.com, a/b@c, and bare @. Repeat @poteto!",
        );
        assert_eq!(mentions, vec!["poteto", "feat/lock", "wt-1", "v1.2"]);
    }
}
