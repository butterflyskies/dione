use crate::config::ConfigParseError;
use camino::Utf8Path;
use serde_json::{Value, json};
use toml_edit::{Array, DocumentMut, Item, Table, value};

pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Whether a `[[channels]]` entry is for the channel `id`, comparing numbers as
/// the gate does.
fn names_channel(entry: &Table, id: &str) -> bool {
    entry.get("id").and_then(Item::as_str).is_some_and(|row| {
        row == id
            || matches!((row.parse::<u64>(), id.parse::<u64>()), (Ok(row), Ok(id)) if row == id)
    })
}

/// Format-preserving editor over the on-disk `config.toml` document.
///
/// `ConfigStore` only loads and edits the TOML document. It never persists and
/// never publishes: both belong exclusively to
/// [`crate::config::ConfigRuntime::mutate`], the single serialization
/// authority for tool mutations. There is deliberately no `save` here — a
/// store that could write the file itself would be a path around the runtime's
/// writer lock.
pub struct ConfigStore {
    doc: DocumentMut,
}

/// Parses TOML for editing. As in [`crate::config::Config::parse`], the parser's
/// own error, which quotes the source line, goes no further.
fn parse_document(text: &str) -> Result<DocumentMut, ConfigParseError> {
    text.parse::<DocumentMut>()
        .map_err(|e| ConfigParseError::new(text, e.span(), e.message(), "syntax error"))
}

impl ConfigStore {
    pub(crate) fn load_blocking(state_dir: &Utf8Path) -> Result<Self, BoxError> {
        let config_path = crate::config::config_path(state_dir);
        let contents = match std::fs::read_to_string(&config_path) {
            Ok(contents) => contents,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => String::new(),
            Err(error) => return Err(error.into()),
        };
        Ok(Self {
            doc: parse_document(&contents)?,
        })
    }

    /// Serializes the edited document back to TOML text.
    pub fn document(&self) -> String {
        self.doc.to_string()
    }

    /// Edit attention through the same serialized config publication path.
    pub fn set_attention(
        &mut self,
        attention: &crate::attention::config::AttentionConfig,
    ) -> Result<(), BoxError> {
        attention.validate().map_err(std::io::Error::other)?;
        let table = parse_document(&toml::to_string(attention)?)?;
        self.doc["attention"] = Item::Table(table.as_table().clone());
        Ok(())
    }

    // ── Read-only config queries ─────────────────────────────────────────────

    /// Return a JSON list of all configured channels (reads from ArcSwap cache).
    pub fn list_channels(state_dir: &Utf8Path) -> Value {
        let config = crate::config::load_config(state_dir);
        let channels: Vec<Value> = config
            .raw
            .channels
            .iter()
            .map(|ch| {
                json!({
                    "id": ch.id,
                    "require_mention": ch.require_mention,
                    "allow_from": ch.allow_from,
                    "mention_exempt": ch.mention_exempt,
                })
            })
            .collect();
        json!({ "channels": channels })
    }

    /// Return a JSON object with the current access config (reads from ArcSwap cache).
    pub fn get_access(state_dir: &Utf8Path) -> Value {
        let config = crate::config::load_config(state_dir);
        json!({
            "dm_policy": match config.raw.access.dm_policy {
                crate::config::DmPolicy::Queue => "queue",
                crate::config::DmPolicy::Drop => "drop",
                crate::config::DmPolicy::Disabled => "disabled",
            },
            "allow_from": config.raw.access.allow_from,
            "admins": config.raw.access.admins,
            "trusted_webhook_creators": config.raw.access.trusted_webhook_creators,
        })
    }

    // ── Channel operations ───────────────────────────────────────────────────

    pub fn find_channel(&self, id: &str) -> Option<usize> {
        self.channel_entries(id).first().copied()
    }

    /// Every entry for the channel `id`, in file order. A file edited by hand can
    /// hold several, and the gate enforces the last.
    fn channel_entries(&self, id: &str) -> Vec<usize> {
        self.doc
            .get("channels")
            .and_then(Item::as_array_of_tables)
            .map(|aot| {
                aot.iter()
                    .enumerate()
                    .filter(|(_, table)| names_channel(table, id))
                    .map(|(index, _)| index)
                    .collect()
            })
            .unwrap_or_default()
    }

    pub fn ensure_channels(&mut self) {
        self.doc
            .entry("channels")
            .or_insert_with(|| Item::ArrayOfTables(toml_edit::ArrayOfTables::new()));
    }

    pub fn channels_mut(&mut self) -> Result<&mut toml_edit::ArrayOfTables, BoxError> {
        self.doc
            .get_mut("channels")
            .and_then(Item::as_array_of_tables_mut)
            .ok_or_else(|| "no channels in config".into())
    }

    pub fn add_channel_entry(
        &mut self,
        id: &str,
        require_mention: bool,
        allow_from: Vec<String>,
        mention_exempt: Vec<String>,
    ) -> Result<(), BoxError> {
        if !self.channel_entries(id).is_empty() {
            return Err(format!("channel {id} already exists in config").into());
        }
        let mut entry = Table::new();
        entry.insert("id", value(id));
        entry.insert("require_mention", value(require_mention));
        let af_arr: Array = allow_from.into_iter().collect();
        entry.insert("allow_from", Item::Value(toml_edit::Value::Array(af_arr)));
        if !mention_exempt.is_empty() {
            let exempt: Array = mention_exempt.into_iter().collect();
            entry.insert("mention_exempt", value(exempt));
        }
        self.ensure_channels();
        self.channels_mut()?.push(entry);
        Ok(())
    }

    pub fn remove_channel_entry(&mut self, id: &str) -> Result<(), BoxError> {
        let entries = self.channel_entries(id);
        if entries.is_empty() {
            return Err(format!("channel {id} not found in config").into());
        }
        let channels = self.channels_mut()?;
        for index in entries.into_iter().rev() {
            channels.remove(index);
        }
        Ok(())
    }

    pub fn update_channel_entry(
        &mut self,
        id: &str,
        require_mention: Option<bool>,
        allow_from: Option<Vec<String>>,
        mention_exempt: Option<Vec<String>>,
    ) -> Result<(), BoxError> {
        if self.channel_entries(id).is_empty() {
            return Err(format!("channel {id} not found in config").into());
        }
        // Every entry for the channel, so that the enforced one changes too.
        for entry in self.channels_mut()?.iter_mut() {
            if !names_channel(entry, id) {
                continue;
            }
            if let Some(rm) = require_mention {
                entry.insert("require_mention", value(rm));
            }
            if let Some(af) = &allow_from {
                let af_arr: Array = af.iter().cloned().collect();
                entry.insert("allow_from", Item::Value(toml_edit::Value::Array(af_arr)));
            }
            if let Some(exempt) = &mention_exempt {
                let exempt: Array = exempt.iter().cloned().collect();
                entry.insert("mention_exempt", value(exempt));
            }
        }
        Ok(())
    }

    // ── Access operations ────────────────────────────────────────────────────

    pub fn ensure_access(&mut self) {
        if !self.doc.contains_key("access") {
            self.doc["access"] = Item::Table(Table::new());
        }
        let access = &mut self.doc["access"];
        if access.get("allow_from").is_none() {
            access["allow_from"] = Item::Value(toml_edit::Value::Array(Array::new()));
        }
    }

    pub fn allow_from_mut(&mut self) -> Result<&mut Array, BoxError> {
        self.doc
            .get_mut("access")
            .and_then(|a| a.get_mut("allow_from"))
            .and_then(Item::as_value_mut)
            .and_then(toml_edit::Value::as_array_mut)
            .ok_or_else(|| "allow_from is not an array".into())
    }

    pub fn set_dm_policy(&mut self, policy: &str) {
        self.ensure_access();
        self.doc["access"]["dm_policy"] = value(policy);
    }

    /// Writes the named `[delivery]` settings and leaves the rest of the
    /// file, comments included, as it was.
    pub fn set_delivery(
        &mut self,
        reply_to_mode: Option<&str>,
        text_chunk_limit: Option<i64>,
        chunk_mode: Option<&str>,
    ) -> Result<(), BoxError> {
        let delivery = self
            .doc
            .entry("delivery")
            .or_insert_with(|| Item::Table(Table::new()))
            .as_table_like_mut()
            .ok_or("delivery is not a table")?;
        let settings = [
            ("reply_to_mode", reply_to_mode.map(toml_edit::Value::from)),
            (
                "text_chunk_limit",
                text_chunk_limit.map(toml_edit::Value::from),
            ),
            ("chunk_mode", chunk_mode.map(toml_edit::Value::from)),
        ];
        for (key, new) in settings {
            let Some(mut new) = new else { continue };
            match delivery.get_mut(key).and_then(Item::as_value_mut) {
                Some(old) => {
                    // A comment at the end of the line belongs to the value.
                    *new.decor_mut() = old.decor().clone();
                    *old = new;
                }
                None => {
                    delivery.insert(key, Item::Value(new));
                }
            }
        }
        Ok(())
    }

    pub fn add_to_allow_from(&mut self, user_id: &str) -> Result<(), BoxError> {
        self.ensure_access();
        let allow_from = self.allow_from_mut()?;
        if allow_from.iter().any(|v| v.as_str() == Some(user_id)) {
            return Err(format!("user_id {user_id} already in allow_from").into());
        }
        allow_from.push(user_id);
        Ok(())
    }

    pub fn ensure_in_allow_from(&mut self, user_id: &str) -> Result<(), BoxError> {
        self.ensure_access();
        let allow_from = self.allow_from_mut()?;
        if !allow_from.iter().any(|v| v.as_str() == Some(user_id)) {
            allow_from.push(user_id);
        }
        Ok(())
    }

    /// Makes `user_id` the one Slack DM user: lists it in
    /// `slack.allowed_users` and sets `slack.direct_message_users` to it.
    pub fn make_slack_dm_user(&mut self, user_id: &str) -> Result<(), BoxError> {
        if self.doc.get("slack").is_none() {
            self.doc["slack"] = Item::Table(Table::new());
        }
        let slack = self.doc["slack"]
            .as_table_like_mut()
            .ok_or("slack is not a table")?;
        if slack.get("allowed_users").is_none() {
            slack.insert(
                "allowed_users",
                Item::Value(toml_edit::Value::Array(Array::new())),
            );
        }
        let allowed = slack
            .get_mut("allowed_users")
            .and_then(Item::as_array_mut)
            .ok_or("slack.allowed_users is not an array")?;
        if !allowed.iter().any(|v| v.as_str() == Some(user_id)) {
            allowed.push(user_id);
        }
        let mut direct = Array::new();
        direct.push(user_id);
        slack.insert(
            "direct_message_users",
            Item::Value(toml_edit::Value::Array(direct)),
        );
        Ok(())
    }

    pub fn remove_from_allow_from(&mut self, user_id: &str) -> Result<(), BoxError> {
        let access = self
            .doc
            .get_mut("access")
            .ok_or_else(|| format!("user_id {user_id} not found in allow_from"))?;
        let allow_from = access["allow_from"]
            .as_array_mut()
            .ok_or_else(|| format!("user_id {user_id} not found in allow_from"))?;

        let before = allow_from.len();
        allow_from.retain(|v| v.as_str() != Some(user_id));
        if allow_from.len() == before {
            return Err(format!("user_id {user_id} not found in allow_from").into());
        }
        Ok(())
    }
}
