use std::collections::{BTreeMap, BTreeSet};

use regex::{Regex, RegexBuilder};
use serde::Deserialize;

type Fields = BTreeMap<String, String>;

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Policy {
    version: u32,
    #[serde(default)]
    required: Vec<String>,
    #[serde(default)]
    derived: Vec<Derived>,
    allow: Rule,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Derived {
    name: String,
    value: Expression,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum Expression {
    FirstNonempty(Vec<String>),
    Lowercase(String),
    Capture(Capture),
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Capture {
    field: String,
    pattern: String,
    group: CaptureGroup,
}

#[derive(Clone, Deserialize)]
#[serde(untagged)]
enum CaptureGroup {
    Index(usize),
    Name(String),
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum Rule {
    All(Vec<Rule>),
    Any(Vec<Rule>),
    Not(Box<Rule>),
    Present(String),
    Eq(Equality),
    EqField(FieldEquality),
    In(Membership),
    Regex(Pattern),
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Equality {
    field: String,
    value: String,
    #[serde(default)]
    case_insensitive: bool,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct FieldEquality {
    left: String,
    right: String,
    #[serde(default)]
    case_insensitive: bool,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Membership {
    field: String,
    values: Vec<String>,
    #[serde(default)]
    case_insensitive: bool,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Pattern {
    field: String,
    pattern: String,
}

pub(super) struct CompiledPolicy {
    policy: Policy,
    patterns: BTreeMap<String, Regex>,
    fields: BTreeSet<String>,
}

impl Policy {
    pub(super) fn compile(self, mut fields: BTreeSet<String>) -> Result<CompiledPolicy, String> {
        if self.version != 1 || self.derived.len() > 64 || self.required.len() > 128 {
            return Err("unsupported or oversized authorization policy".to_owned());
        }
        let mut patterns = BTreeMap::new();
        for derived in &self.derived {
            if derived.name.is_empty() || derived.name.len() > 128 || fields.contains(&derived.name) {
                return Err("derived field names must be unique and nonempty".to_owned());
            }
            match &derived.value {
                Expression::FirstNonempty(sources) => {
                    if sources.is_empty() || sources.len() > 128 {
                        return Err("first_nonempty requires a bounded nonempty field list".to_owned());
                    }
                    for source in sources {
                        require_field(&fields, source)?;
                    }
                }
                Expression::Lowercase(source) => require_field(&fields, source)?,
                Expression::Capture(capture) => {
                    require_field(&fields, &capture.field)?;
                    compile_pattern(&mut patterns, &capture.pattern)?;
                    let regex = &patterns[&capture.pattern];
                    let valid = match &capture.group {
                        CaptureGroup::Index(index) => *index < regex.captures_len(),
                        CaptureGroup::Name(name) => regex.capture_names().flatten().any(|item| item == name),
                    };
                    if !valid {
                        return Err("capture group does not exist".to_owned());
                    }
                }
            }
            fields.insert(derived.name.clone());
        }
        for field in &self.required {
            require_field(&fields, field)?;
        }
        self.allow.validate(&fields, &mut patterns, 0, &mut 0)?;
        Ok(CompiledPolicy {
            policy: self,
            patterns,
            fields,
        })
    }
}

fn require_field(fields: &BTreeSet<String>, field: &str) -> Result<(), String> {
    if fields.contains(field) {
        Ok(())
    } else {
        Err("policy references an undeclared or forward-referenced field".to_owned())
    }
}

fn compile_pattern(patterns: &mut BTreeMap<String, Regex>, pattern: &str) -> Result<(), String> {
    if pattern.is_empty() || pattern.len() > 4096 {
        return Err("policy regex must contain 1..=4096 bytes".to_owned());
    }
    if !patterns.contains_key(pattern) {
        let regex = RegexBuilder::new(&format!(r"\A(?:{pattern})\z"))
            .size_limit(1_048_576)
            .build()
            .map_err(|_| "invalid or oversized policy regex".to_owned())?;
        patterns.insert(pattern.to_owned(), regex);
    }
    Ok(())
}

impl Rule {
    fn validate(
        &self,
        fields: &BTreeSet<String>,
        patterns: &mut BTreeMap<String, Regex>,
        depth: usize,
        count: &mut usize,
    ) -> Result<(), String> {
        *count += 1;
        if depth > 16 || *count > 256 {
            return Err("authorization rule exceeds the nesting or node limit".to_owned());
        }
        match self {
            Self::All(rules) | Self::Any(rules) => {
                if rules.is_empty() {
                    return Err("all and any require at least one rule".to_owned());
                }
                for rule in rules {
                    rule.validate(fields, patterns, depth + 1, count)?;
                }
            }
            Self::Not(rule) => rule.validate(fields, patterns, depth + 1, count)?,
            Self::Present(field) => require_field(fields, field)?,
            Self::Eq(rule) => {
                require_field(fields, &rule.field)?;
                validate_literal(&rule.value)?;
            }
            Self::EqField(rule) => {
                require_field(fields, &rule.left)?;
                require_field(fields, &rule.right)?;
            }
            Self::In(rule) => {
                require_field(fields, &rule.field)?;
                if rule.values.is_empty() || rule.values.len() > 1024 {
                    return Err("in requires 1..=1024 values".to_owned());
                }
                for value in &rule.values {
                    validate_literal(value)?;
                }
            }
            Self::Regex(rule) => {
                require_field(fields, &rule.field)?;
                compile_pattern(patterns, &rule.pattern)?;
            }
        }
        Ok(())
    }

    fn evaluate(&self, fields: &Fields, patterns: &BTreeMap<String, Regex>) -> Option<bool> {
        match self {
            Self::All(rules) => {
                let mut unknown = false;
                for rule in rules {
                    match rule.evaluate(fields, patterns) {
                        Some(false) => return Some(false),
                        None => unknown = true,
                        Some(true) => {}
                    }
                }
                (!unknown).then_some(true)
            }
            Self::Any(rules) => {
                let mut unknown = false;
                for rule in rules {
                    match rule.evaluate(fields, patterns) {
                        Some(true) => return Some(true),
                        None => unknown = true,
                        Some(false) => {}
                    }
                }
                (!unknown).then_some(false)
            }
            Self::Not(rule) => rule.evaluate(fields, patterns).map(|matched| !matched),
            // Absence is unknown, including under `not`, never an authorization grant.
            Self::Present(field) => field_value(fields, field).map(|_| true),
            Self::Eq(rule) => {
                field_value(fields, &rule.field).map(|value| equal(value, &rule.value, rule.case_insensitive))
            }
            Self::EqField(rule) => Some(equal(
                field_value(fields, &rule.left)?,
                field_value(fields, &rule.right)?,
                rule.case_insensitive,
            )),
            Self::In(rule) => field_value(fields, &rule.field).map(|value| {
                rule.values
                    .iter()
                    .any(|candidate| equal(value, candidate, rule.case_insensitive))
            }),
            Self::Regex(rule) => field_value(fields, &rule.field).map(|value| patterns[&rule.pattern].is_match(value)),
        }
    }
}

fn validate_literal(value: &str) -> Result<(), String> {
    if value.is_empty() || value.len() > 4096 {
        Err("policy values must contain 1..=4096 bytes".to_owned())
    } else {
        Ok(())
    }
}

fn field_value<'a>(fields: &'a Fields, field: &str) -> Option<&'a str> {
    fields
        .get(field)
        .map(String::as_str)
        .filter(|value| !value.trim().is_empty())
}

fn equal(left: &str, right: &str, case_insensitive: bool) -> bool {
    if case_insensitive {
        left.eq_ignore_ascii_case(right)
    } else {
        left == right
    }
}

impl CompiledPolicy {
    pub(super) fn has_field(&self, field: &str) -> bool {
        self.fields.contains(field)
    }

    pub(super) fn evaluate(&self, fields: &mut Fields) -> bool {
        for derived in &self.policy.derived {
            let value = match &derived.value {
                Expression::FirstNonempty(sources) => sources
                    .iter()
                    .find_map(|source| field_value(fields, source).map(str::to_owned)),
                Expression::Lowercase(source) => field_value(fields, source).map(str::to_ascii_lowercase),
                Expression::Capture(capture) => field_value(fields, &capture.field)
                    .and_then(|value| self.patterns[&capture.pattern].captures(value))
                    .and_then(|groups| match &capture.group {
                        CaptureGroup::Index(index) => groups.get(*index),
                        CaptureGroup::Name(name) => groups.name(name),
                    })
                    .map(|value| value.as_str().to_owned()),
            };
            if let Some(value) = value.filter(|value| !value.trim().is_empty()) {
                fields.insert(derived.name.clone(), value);
            }
        }
        self.policy
            .required
            .iter()
            .all(|field| field_value(fields, field).is_some())
            && self.policy.allow.evaluate(fields, &self.patterns) == Some(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn compile(value: serde_json::Value) -> Result<CompiledPolicy, Box<dyn std::error::Error>> {
        let policy: Policy = serde_json::from_value(value)?;
        Ok(policy.compile(
            ["caller", "legacy", "preferred", "tenant", "issuer"]
                .into_iter()
                .map(str::to_owned)
                .collect(),
        )?)
    }

    #[test]
    fn structured_derivations_and_alternatives_remain_default_deny() -> Result<(), Box<dyn std::error::Error>> {
        let policy = compile(serde_json::json!({
            "version": 1, "required": ["legacy", "caller", "tenant"],
            "derived": [
                {"name":"path","value":{"first_nonempty":["preferred","legacy"]}},
                {"name":"segment","value":{"capture":{"field":"path","pattern":"/a/(?P<tenant>[^/]+)/c/d/e/f/g/h","group":"tenant"}}},
                {"name":"normalized","value":{"lowercase":"segment"}},
                {"name":"issuer_tenant","value":{"capture":{"field":"issuer","pattern":"https://id[123]\\.example/([^/]+)","group":1}}}
            ],
            "allow":{"all":[
                {"eq_field":{"left":"normalized","right":"tenant","case_insensitive":true}},
                {"eq_field":{"left":"issuer_tenant","right":"tenant","case_insensitive":true}},
                {"any":[{"in":{"field":"caller","values":["sender-a"],"case_insensitive":true}},
                        {"eq":{"field":"caller","value":"sender-b"}}]}
            ]}
        }))?;
        let valid = BTreeMap::from([
            ("caller".to_owned(), "SENDER-A".to_owned()),
            ("legacy".to_owned(), "/a/TEAM/c/d/e/f/g/h".to_owned()),
            ("tenant".to_owned(), "team".to_owned()),
            ("issuer".to_owned(), "https://id2.example/team".to_owned()),
        ]);
        assert!(policy.evaluate(&mut valid.clone()));
        for (field, value) in [
            ("legacy", ""),
            ("legacy", "/a/TEAM/c/d/e/f/g/h/extra"),
            ("preferred", "/a/other/c/d/e/f/g/h"),
            ("caller", "sender-c"),
            ("issuer", "prefixhttps://id2.example/team"),
            ("issuer", "https://id2.example/other"),
        ] {
            let mut fields = valid.clone();
            fields.insert(field.to_owned(), value.to_owned());
            assert!(!policy.evaluate(&mut fields), "unexpected admission for {field}");
        }
        Ok(())
    }

    #[test]
    fn missing_values_do_not_become_matches_under_not() -> Result<(), Box<dyn std::error::Error>> {
        let policy =
            compile(serde_json::json!({"version":1,"allow":{"not":{"eq":{"field":"caller","value":"denied"}}}}))?;
        assert!(!policy.evaluate(&mut BTreeMap::new()));
        assert!(!policy.evaluate(&mut BTreeMap::from([("caller".to_owned(), "".to_owned())])));
        assert!(policy.evaluate(&mut BTreeMap::from([("caller".to_owned(), "permitted".to_owned())])));
        Ok(())
    }

    #[test]
    fn malformed_policy_fails_at_startup() {
        for value in [
            serde_json::json!({"version":2,"allow":{"present":"caller"}}),
            serde_json::json!({"version":1,"allow":{"all":[]}}),
            serde_json::json!({"version":1,"allow":{"present":"unknown"}}),
            serde_json::json!({"version":1,"allow":{"regex":{"field":"caller","pattern":"["}}}),
            serde_json::json!({"version":1,"derived":[{"name":"caller","value":{"lowercase":"tenant"}}],"allow":{"present":"caller"}}),
            serde_json::json!({"version":1,"derived":[{"name":"next","value":{"lowercase":"later"}},{"name":"later","value":{"lowercase":"caller"}}],"allow":{"present":"next"}}),
            serde_json::json!({"version":1,"derived":[{"name":"next","value":{"capture":{"field":"caller","pattern":"(.*)","group":2}}}],"allow":{"present":"next"}}),
        ] {
            assert!(compile(value).is_err());
        }
    }
}
