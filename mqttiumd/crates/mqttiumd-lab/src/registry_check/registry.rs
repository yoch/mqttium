//! The rows of one machine of the P1 registry, read from the catalogue and
//! the transition table, and the selection of the one row a guard point
//! falls in.

use std::collections::BTreeMap;

use serde_json::Value;

/// A guard point: the value of every guard dimension of an event class, in
/// the order the catalogue lists them.
pub type GuardPoint = Vec<(String, String)>;

/// One row of the transition table.
#[derive(Clone, Debug)]
pub struct Rule {
    pub id: String,
    pub state_class: String,
    pub event_class: String,
    /// The values each named dimension covers; an absent dimension covers
    /// every value.
    pub guards: BTreeMap<String, Vec<String>>,
    pub disposition: String,
    pub next_state_class: String,
    pub required: Vec<String>,
    pub forbidden: Vec<String>,
}

impl Rule {
    fn covers(&self, point: &GuardPoint) -> bool {
        point.iter().all(|(dimension, value)| {
            self.guards
                .get(dimension)
                .is_none_or(|values| values.iter().any(|v| v == value))
        })
    }
}

/// The rows of one machine and the vocabulary they are written in.
#[derive(Clone, Debug)]
pub struct Registry {
    pub machine: String,
    pub rules: Vec<Rule>,
    pub state_classes: Vec<String>,
    pub event_classes: Vec<String>,
    /// The dimensions of each event class, in catalogue order.
    pub event_dimensions: BTreeMap<String, Vec<String>>,
    /// The values of each dimension, in catalogue order.
    pub dimension_values: BTreeMap<String, Vec<String>>,
    /// `effect_capacity: sufficient` counts the room of the held answer of
    /// another exchange that a step releases beside its own effects.
    pub bystander_room: bool,
    /// The machine whose events the same inputs are (`release_continuation`
    /// beside `inbound_qos2`), checked in the same exploration.
    pub companion: Option<Box<Registry>>,
}

/// The clause of `effect_capacity: sufficient` that counts a released
/// held answer of another exchange (record 0050).
pub const BYSTANDER_CLAUSE: &str =
    "the box can also hold the held answer of another exchange that the step releases";

fn strings(value: &Value, what: &str) -> Result<Vec<String>, String> {
    value
        .as_array()
        .ok_or_else(|| format!("{what} is not an array"))?
        .iter()
        .map(|item| {
            item.as_str()
                .map(str::to_owned)
                .ok_or_else(|| format!("{what} holds a non-string"))
        })
        .collect()
}

fn text(value: &Value, field: &str) -> Result<String, String> {
    value[field]
        .as_str()
        .map(str::to_owned)
        .ok_or_else(|| format!("missing string field {field}"))
}

impl Registry {
    /// Reads the rows of `machine` from parsed `p1.catalog.json` and
    /// `p1.transitions.json`.
    pub fn load(catalog: &Value, transitions: &Value, machine: &str) -> Result<Self, String> {
        let mut dimension_values = BTreeMap::new();
        let mut bystander_room = false;
        for dimension in catalog["guard_dimensions"]
            .as_array()
            .ok_or("catalogue without guard_dimensions")?
        {
            if dimension["name"] == "effect_capacity" {
                bystander_room =
                    dimension["values"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .any(|value| {
                            value["value"] == "sufficient"
                                && value["meaning"]
                                    .as_str()
                                    .is_some_and(|meaning| meaning.contains(BYSTANDER_CLAUSE))
                        });
            }
            let values = dimension["values"]
                .as_array()
                .ok_or("dimension without values")?
                .iter()
                .map(|value| text(value, "value"))
                .collect::<Result<Vec<_>, _>>()?;
            dimension_values.insert(text(dimension, "name")?, values);
        }
        let mut all_event_dimensions = BTreeMap::new();
        for event in catalog["event_classes"]
            .as_array()
            .ok_or("catalogue without event_classes")?
        {
            all_event_dimensions.insert(
                text(event, "name")?,
                strings(&event["guard_dimensions"], "guard_dimensions")?,
            );
        }
        let entry = catalog["machines"]
            .as_array()
            .ok_or("catalogue without machines")?
            .iter()
            .find(|entry| entry["name"] == machine)
            .ok_or_else(|| format!("no machine {machine} in the catalogue"))?;
        let state_classes = strings(&entry["state_classes"], "state_classes")?;
        let event_classes = strings(&entry["event_classes"], "event_classes")?;
        let mut event_dimensions = BTreeMap::new();
        for event in &event_classes {
            let dimensions = all_event_dimensions
                .get(event)
                .ok_or_else(|| format!("event class {event} is not in the catalogue"))?;
            event_dimensions.insert(event.clone(), dimensions.clone());
        }
        let mut rules = Vec::new();
        for row in transitions["rules"]
            .as_array()
            .ok_or("transition table without rules")?
        {
            if row["machine"] != machine {
                continue;
            }
            let mut guards = BTreeMap::new();
            if let Some(partition) = row["guard_partition"].as_object() {
                for (dimension, values) in partition {
                    guards.insert(dimension.clone(), strings(values, "guard values")?);
                }
            }
            rules.push(Rule {
                id: text(row, "id")?,
                state_class: text(row, "state_class")?,
                event_class: text(row, "event_class")?,
                guards,
                disposition: text(row, "disposition")?,
                next_state_class: text(row, "next_state_class")?,
                required: strings(&row["required_effects"], "required_effects")?,
                forbidden: strings(&row["forbidden_effects"], "forbidden_effects")?,
            });
        }
        Ok(Self {
            machine: machine.to_owned(),
            rules,
            state_classes,
            event_classes,
            event_dimensions,
            dimension_values,
            bystander_room,
            companion: None,
        })
    }

    /// The index of the one rule that covers `point` of `event` in `state`.
    pub fn select(&self, state: &str, event: &str, point: &GuardPoint) -> Result<usize, String> {
        let mut found = self.rules.iter().enumerate().filter(|(_, rule)| {
            rule.state_class == state && rule.event_class == event && rule.covers(point)
        });
        match (found.next(), found.next()) {
            (Some((index, _)), None) => Ok(index),
            (None, _) => Err(format!("no rule covers {}", point_key(state, event, point))),
            (Some((a, _)), Some((b, _))) => Err(format!(
                "{} and {} both cover {}",
                self.rules[a].id,
                self.rules[b].id,
                point_key(state, event, point)
            )),
        }
    }

    /// Every guard point of the machine, with the rule that covers it.
    pub fn points(&self) -> Result<Vec<(String, String, GuardPoint, usize)>, String> {
        let mut points = Vec::new();
        for state in &self.state_classes {
            for event in &self.event_classes {
                let mut partial: Vec<GuardPoint> = vec![Vec::new()];
                for dimension in &self.event_dimensions[event] {
                    let values = self
                        .dimension_values
                        .get(dimension)
                        .ok_or_else(|| format!("unknown dimension {dimension}"))?;
                    partial = partial
                        .into_iter()
                        .flat_map(|point| {
                            values.iter().map(move |value| {
                                let mut next = point.clone();
                                next.push((dimension.clone(), value.clone()));
                                next
                            })
                        })
                        .collect();
                }
                for point in partial {
                    let rule = self.select(state, event, &point)?;
                    points.push((state.clone(), event.clone(), point, rule));
                }
            }
        }
        Ok(points)
    }
}

/// A printable, sortable name of a guard point.
pub fn point_key(state: &str, event: &str, point: &GuardPoint) -> String {
    let guards: Vec<String> = point.iter().map(|(d, v)| format!("{d}={v}")).collect();
    format!("{state} x {event} [{}]", guards.join(", "))
}
