//! Shown text of inbound Discord embeds.

use crate::{
    attention::types::content_hash,
    core::events::{EmbedText, RichEmbeds},
    harness::presentation::with_embeds,
};
use serenity::model::channel::{Embed, Message};

/// The only embed type a sender composes; Discord generates every other type
/// (link unfurls, media previews, poll results) from content it fetched itself.
const SENDER_COMPOSED: &str = "rich";

/// How PluralKit ends the author name of the embed that quotes the message a
/// proxied reply answers. It finds its own embeds by this too.
const PLURALKIT_REPLY: &str = "\u{2004}\u{21a9}\u{fe0f}";

/// The quote is someone else's text, and they may be a person Dione ignores.
fn quotes_a_reply(embed: &Embed) -> bool {
    embed
        .author
        .as_ref()
        .is_some_and(|author| author.name.ends_with(PLURALKIT_REPLY))
}

impl RichEmbeds {
    /// Builds the shown form of a message's embeds for every inbound path.
    ///
    /// The filter is on the embed, never on the message author.
    pub(crate) fn from_discord(embeds: &[Embed]) -> Self {
        Self::capped(
            embeds
                .iter()
                .filter(|embed| {
                    embed.kind.as_deref() == Some(SENDER_COMPOSED) && !quotes_a_reply(embed)
                })
                .map(|embed| EmbedText {
                    title: embed.title.as_deref(),
                    description: embed.description.as_deref(),
                    fields: embed
                        .fields
                        .iter()
                        .map(|field| (field.name.as_str(), field.value.as_str()))
                        .collect(),
                    footer: embed.footer.as_ref().map(|footer| footer.text.as_str()),
                    url: embed.url.as_deref(),
                }),
        )
    }
}

/// Whether the shown text of `message` matches the hash it was saved with, with
/// or without its embeds: a new message is saved with them, an edit without. So
/// a message saved without embeds matches even if it has gained one since.
pub(crate) fn reads_as_saved(message: &Message, saved_hash: &str) -> bool {
    let embeds = RichEmbeds::from_discord(&message.embeds);
    let shown = with_embeds(&message.content, &embeds);
    content_hash(&message.content) == saved_hash || content_hash(&shown) == saved_hash
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn embeds(wire: Value) -> Vec<Embed> {
        serde_json::from_value(wire).expect("valid embed JSON")
    }

    fn titles(shown: &RichEmbeds) -> Vec<&str> {
        shown
            .embeds()
            .iter()
            .map(|embed| embed.title().unwrap_or_default())
            .collect()
    }

    /// TC-04: only sender-composed embeds are shown, whoever the author is.
    #[test]
    fn only_rich_embeds_are_shown() {
        let wire = embeds(json!([
            {"type": "link", "title": "link"},
            {"type": "article", "title": "article"},
            {"type": "image", "title": "image"},
            {"type": "video", "title": "video"},
            {"type": "gifv", "title": "gifv"},
            {"type": "poll_result", "title": "poll"},
            {"type": "future_kind", "title": "unknown"},
            {"title": "untyped"},
            {"type": "rich", "title": "kept"},
        ]));
        let shown = RichEmbeds::from_discord(&wire);
        assert_eq!(titles(&shown), ["kept"]);
        assert!(!shown.is_truncated());
        assert!(RichEmbeds::from_discord(&[]).is_empty());
    }

    #[test]
    fn a_pluralkit_reply_quote_is_not_shown() {
        let wire = embeds(json!([
            {
                "type": "rich",
                "author": {"name": "Someone\u{2004}\u{21a9}\u{fe0f}"},
                "description": "**[Reply to:](https://discord.com/channels/1/2/3)** their words",
            },
            {"type": "rich", "author": {"name": "Alertmanager"}, "title": "kept"},
        ]));
        assert_eq!(titles(&RichEmbeds::from_discord(&wire)), ["kept"]);
        assert!(RichEmbeds::from_discord(&wire[..1]).is_empty());
    }

    /// TC-05: only title, description, fields, footer text and url survive.
    #[test]
    fn hidden_embed_parts_never_reach_the_shown_form() {
        let wire = embeds(json!([{
            "type": "rich",
            "title": "shown title",
            "description": "shown description",
            "url": "https://example.invalid/shown",
            "color": 3_447_003,
            "timestamp": "2026-01-01T00:00:00+00:00",
            "footer": {"text": "shown footer", "icon_url": "https://example.invalid/footer-icon"},
            "author": {"name": "Hidden Author Name", "url": "https://example.invalid/hidden-author"},
            "provider": {"name": "Hidden Provider", "url": "https://example.invalid/hidden-provider"},
            "image": {"url": "https://example.invalid/hidden-image.png"},
            "thumbnail": {"url": "https://example.invalid/hidden-thumbnail.png"},
            "video": {"url": "https://example.invalid/hidden-video.mp4"},
            "fields": [{"name": "shown name", "value": "shown value", "inline": true}],
        }]));
        let shown = RichEmbeds::from_discord(&wire);
        let [embed] = shown.embeds() else {
            panic!("one shown embed");
        };
        assert_eq!(embed.title(), Some("shown title"));
        assert_eq!(embed.description(), Some("shown description"));
        assert_eq!(embed.url(), Some("https://example.invalid/shown"));
        assert_eq!(embed.footer(), Some("shown footer"));
        assert_eq!(
            embed
                .fields()
                .iter()
                .map(|field| (field.name(), field.value()))
                .collect::<Vec<_>>(),
            [("shown name", "shown value")]
        );
        let debug = format!("{shown:?}");
        for hidden in ["Hidden", "hidden-", "icon", "3447003", "2026-01-01"] {
            assert!(!debug.contains(hidden), "{hidden} leaked into {debug}");
        }
    }

    #[test]
    fn rich_embeds_without_text_are_not_shown() {
        let wire = embeds(json!([
            {"type": "rich", "image": {"url": "https://example.invalid/only-image.png"}},
            {"type": "rich", "title": ""},
            {"type": "rich", "description": "kept"},
        ]));
        let shown = RichEmbeds::from_discord(&wire);
        assert_eq!(shown.len(), 1);
        assert_eq!(shown.embeds()[0].description(), Some("kept"));
    }

    /// TC-06: every limit cuts on a char boundary and marks the result.
    #[test]
    fn each_limit_cuts_multibyte_text_on_a_char_boundary() {
        // Four-byte chars make any byte-offset cut panic or split a char.
        let snail = |count: usize| "🐌".repeat(count);
        for (wire, kept) in [
            (json!({"type": "rich", "title": snail(257)}), 256),
            (json!({"type": "rich", "description": snail(4097)}), 4096),
            (
                json!({"type": "rich", "footer": {"text": snail(2049)}}),
                2048,
            ),
            (json!({"type": "rich", "url": snail(2049)}), 2048),
            (
                json!({"type": "rich", "fields": [{"name": snail(257), "value": "v"}]}),
                256,
            ),
            (
                json!({"type": "rich", "fields": [{"name": "n", "value": snail(1025)}]}),
                1024,
            ),
        ] {
            let shown = RichEmbeds::from_discord(&embeds(json!([wire.clone()])));
            let embed = &shown.embeds()[0];
            let text = [
                embed.title(),
                embed.description(),
                embed.footer(),
                embed.url(),
            ]
            .into_iter()
            .flatten()
            .chain(
                embed
                    .fields()
                    .iter()
                    .flat_map(|field| [field.name(), field.value()]),
            )
            .find(|text| text.starts_with('🐌'))
            .expect("cut text");
            assert_eq!(text, snail(kept), "{wire}");
            assert!(shown.is_truncated(), "{wire}");
        }
        let exact =
            RichEmbeds::from_discord(&embeds(json!([{"type": "rich", "title": snail(256)}])));
        assert_eq!(exact.embeds()[0].title(), Some(snail(256).as_str()));
        assert!(!exact.is_truncated());
    }

    #[test]
    fn total_limit_spans_embeds_and_drops_what_is_left() {
        let description = "é".repeat(4096);
        let wire = embeds(json!([
            {"type": "rich", "description": description},
            {"type": "rich", "description": description},
            {"type": "rich", "title": "after the budget"},
        ]));
        let shown = RichEmbeds::from_discord(&wire);
        assert_eq!(shown.len(), 2);
        assert_eq!(shown.embeds()[0].description(), Some(description.as_str()));
        assert_eq!(
            shown.embeds()[1].description(),
            Some("é".repeat(6000 - 4096).as_str())
        );
        assert!(shown.is_truncated());
    }

    #[test]
    fn eleventh_embed_and_twenty_sixth_field_are_dropped() {
        let wire = embeds(Value::Array(
            (0..11)
                .map(|index| json!({"type": "rich", "title": index.to_string()}))
                .collect(),
        ));
        let shown = RichEmbeds::from_discord(&wire);
        assert_eq!(
            titles(&shown),
            ["0", "1", "2", "3", "4", "5", "6", "7", "8", "9"]
        );
        assert!(shown.is_truncated());
        let ten = RichEmbeds::from_discord(&wire[..10]);
        assert_eq!(ten.len(), 10);
        assert!(!ten.is_truncated());

        let fields = |count: usize| {
            Value::Array(
                (0..count)
                    .map(|index| json!({"name": index.to_string(), "value": "v"}))
                    .collect(),
            )
        };
        let shown =
            RichEmbeds::from_discord(&embeds(json!([{"type": "rich", "fields": fields(26)}])));
        assert_eq!(shown.embeds()[0].fields().len(), 25);
        assert_eq!(shown.embeds()[0].fields()[24].name(), "24");
        assert!(shown.is_truncated());
        let full =
            RichEmbeds::from_discord(&embeds(json!([{"type": "rich", "fields": fields(25)}])));
        assert_eq!(full.embeds()[0].fields().len(), 25);
        assert!(!full.is_truncated());
    }
}
