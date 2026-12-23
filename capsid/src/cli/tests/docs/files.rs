use std::{iter, path::Path};

use capsid_core::{ErrorReport, testing::Result};
use capsid_egress::access::Definition;
use capsid_error::{Error, Result as Checked};
use capsid_model::{
    Validate, cluster_file, dev, durable,
    edge::addresses,
    function,
    image::steps::Steps,
    job,
    kind::{KindFile, ObjectFile},
    pool, workload,
};
use serde::de::DeserializeOwned;
use toml::{Table, Value};

use super::pages::{self, Block};
use crate::script;

// A file that a command reads, with the fields that a part of it lacks.
struct Format {
    name: &'static str,

    least: &'static str,

    check: fn(Table) -> Checked<()>,
}

const SCRIPT: Format = Format {
    name: "script.toml",
    least: "name = 'x'",
    check: |table| parsed::<script::Definition>(table)?.spec().map(drop),
};

const DEV: Format = Format {
    name: "capsid.toml",
    least: "[environment]\nname = 'x'\nimage = 'a.example/x:1'",
    check: valid::<dev::File>,
};

const CLUSTER: Format = Format {
    name: "cluster.toml",
    least: "name = 'x'\n[[host]]\nname = 'a'\nssh = 'root@a.example'\naddress = '10.0.0.1'\nrole = 'controller'",
    check: valid::<cluster_file::ClusterFile>,
};

const FORMATS: &[Format] = &[
    Format {
        name: "a manifest",
        least: "name = 'x'\nkind = 'service'\nimage = 'a.example/x:1'\npublished_ports = ['8080:80']",
        check: valid::<workload::Spec>,
    },
    Format {
        name: "a job's manifest",
        least: "name = 'x'\nkind = 'job'\nimage = 'a.example/x:1'",
        check: valid::<workload::Spec>,
    },
    // A part may name the ledger or the service of a database called `kv`.
    Format {
        name: "a manifest with a ledger",
        least: "name = 'x'\nkind = 'service'\nimage = 'a.example/x:1'\nledgers = [{ name = 'kv', access = 'append' }]\n[private_network]\nnetwork = '0191f0a0-7000-7000-8000-000000000001'\nprovide = ['kv:8080']",
        check: valid::<workload::Spec>,
    },
    Format {
        name: "a pool",
        least: "name = 'x'\nimage = 'a.example/x:1'",
        check: valid::<pool::Spec>,
    },
    Format {
        name: "a function",
        least: "name = 'x'\nimage = 'a.example/x:1'\nargv = ['x']",
        check: valid::<function::Spec>,
    },
    Format {
        name: "a durable class",
        least: "name = 'x'",
        check: valid::<durable::ClassSpec>,
    },
    Format {
        name: "a job group",
        least: "name = 'x'\nimage = 'a.example/x:1'",
        check: valid::<job::group::Spec>,
    },
    Format {
        name: "a shared address",
        least: "",
        check: valid::<addresses::AddressSpec>,
    },
    Format {
        name: "a kind",
        least: "",
        check: |table| Ok(parsed::<KindFile>(table)?.spec.validate()?),
    },
    Format {
        name: "an object",
        least: "",
        check: |table| parsed::<ObjectFile>(table).map(drop),
    },
    Format {
        name: "steps",
        least: "",
        check: valid::<Steps>,
    },
    SCRIPT,
    DEV,
    CLUSTER,
];

const ID: &str = "0191f0a0-7000-7000-8000-000000000001";

// A digest that a command printed.
const DIGEST: &str = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

// Files of the programs in the examples.
const OTHERS: [&str; 2] = ["Cargo.toml", "pyproject.toml"];

fn parsed<T: DeserializeOwned>(table: Table) -> Checked<T> {
    Value::Table(table)
        .try_into()
        .map_err(|error| Error::invalid("the fields don't fit").with_source(error))
}

fn valid<T: DeserializeOwned + Validate>(table: Table) -> Checked<()> {
    Ok(parsed::<T>(table)?.validate()?)
}

#[test]
fn test_the_toml_files_of_the_pages_are_valid() -> Result {
    let mut problems = Vec::new();
    for page in pages::all()? {
        let mut shown = Vec::new();
        for block in page.blocks.iter().filter(|block| block.language == "toml") {
            if let Err(error) = check(block, &mut shown) {
                problems.push(format!("{}:{}: {}", page.name, block.line, error.report()));
            }
        }
    }
    assert!(
        problems.is_empty(),
        "these TOML blocks in www/docs/content/docs are no file that Capsid reads:\n{}",
        problems.join("\n")
    );
    Ok(())
}

// A block is a whole file, or a part of one that the page has shown before, or
// of the least that a format takes: more fields, more entries of its lists, or
// lines for one of its tables. The names of three files fix their format.
fn check(block: &Block, shown: &mut Vec<Table>) -> Checked<()> {
    let table: Table = toml::from_str(&filled(&block.code))
        .map_err(|error| Error::invalid("not TOML").with_source(error))?;
    let file = block
        .title
        .as_deref()
        .and_then(|title| Path::new(title).file_name()?.to_str());
    if file.is_some_and(|file| OTHERS.contains(&file)) {
        return Ok(());
    }

    let fixed: Vec<&Format> = [&SCRIPT, &DEV, &CLUSTER]
        .into_iter()
        .filter(|format| file == Some(format.name))
        .collect();
    let formats = if fixed.is_empty() {
        FORMATS.iter().collect()
    } else {
        fixed
    };

    let mut refusals = Vec::new();
    for format in formats {
        let least: Table = toml::from_str(format.least).unwrap_or_default();
        let bases = iter::once(least.clone()).chain(shown.iter().rev().map(|before| {
            let mut base = before.clone();
            complete(&mut base, least.clone());
            base
        }));
        let mut first = None;
        for base in iter::once(Table::new()).chain(bases) {
            let is_part = !base.is_empty();
            for whole in wholes(&table, &base) {
                match (format.check)(whole.clone()) {
                    Ok(()) => {
                        shown.push(whole);
                        return Ok(());
                    }
                    // The least file explains best what is wrong with a part.
                    Err(error) if is_part && first.is_none() => first = Some(error),
                    Err(_) => {}
                }
            }
        }
        refusals.extend(first.map(|error| (format.name, error.report().to_string())));
    }
    Err(Error::invalid(explained(&refusals)))
}

fn wholes(part: &Table, base: &Table) -> Vec<Table> {
    let mut whole = part.clone();
    complete(&mut whole, base.clone());

    let mut longer = whole.clone();
    for (name, value) in &mut longer {
        if let (Value::Array(entries), Some(Value::Array(before))) = (value, base.get(name))
            && entries != before
        {
            entries.splice(0..0, before.iter().cloned());
        }
    }

    let nested = base
        .iter()
        .filter(|(_, value)| value.is_table())
        .map(|(name, _)| {
            let mut whole = Table::from_iter([(name.clone(), Value::Table(part.clone()))]);
            complete(&mut whole, base.clone());
            whole
        });
    [whole, longer].into_iter().chain(nested).collect()
}

// Leaves out the formats that don't know the block's fields, unless none does.
fn explained(refusals: &[(&str, String)]) -> String {
    let near: Vec<String> = refusals
        .iter()
        .filter(|(_, reason)| !reason.contains("unknown field"))
        .map(|(name, reason)| format!("\n  as {name}: {}", reason.trim_end()))
        .collect();
    if near.is_empty() {
        "no file has these fields together".to_owned()
    } else {
        near.concat()
    }
}

// The IDs, URLs, and keys that a reader fills in, as the guide writes them.
fn filled(code: &str) -> String {
    code.split('"')
        .map(|text| {
            let is_placeholder = text
                .bytes()
                .all(|byte| byte.is_ascii_uppercase() || byte == b'_');
            match text {
                "BUNDLE_ID" => DIGEST,
                _ if is_placeholder && text.ends_with("_ID") => ID,
                _ if is_placeholder && text.ends_with("_URL") => "https://a.example",
                "CACHE_KEY" => "a.example-1:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
                _ => text,
            }
        })
        .collect::<Vec<_>>()
        .join("\"")
}

// Adds the fields of `least` that the table doesn't set.
fn complete(table: &mut Table, least: Table) {
    for (name, value) in least {
        match (table.get_mut(&name), value) {
            (None, value) => {
                table.insert(name, value);
            }
            (Some(Value::Table(inner)), Value::Table(least)) => complete(inner, least),
            (Some(_), _) => {}
        }
    }
}

#[test]
fn test_the_egress_files_of_the_pages_are_valid() -> Result {
    let mut problems = Vec::new();
    let mut checked = 0;
    for page in pages::all()? {
        for block in page.blocks.iter().filter(|block| block.language == "json") {
            let Some(result) = check_egress(&block.code) else {
                continue;
            };
            checked += 1;
            if let Err(error) = result {
                problems.push(format!("{}:{}: {}", page.name, block.line, error.report()));
            }
        }
    }
    assert!(checked > 0, "the pages have no egress policy");
    assert!(
        problems.is_empty(),
        "these egress policies and broker routes in www/docs/content/docs aren't valid:\n{}",
        problems.join("\n")
    );
    Ok(())
}

// `None` for JSON that is something else.
fn check_egress(code: &str) -> Option<Checked<()>> {
    let value: serde_json::Value = serde_json::from_str(&filled(code)).ok()?;
    let fields = value.as_object()?;
    (fields.contains_key("kind") && fields.contains_key("spec")).then(|| {
        let definition: Definition = serde_json::from_value(value)
            .map_err(|error| Error::invalid("the fields don't fit").with_source(error))?;
        Ok(definition.validate()?)
    })
}

#[test]
fn test_a_title_fixes_the_format() {
    let refused = |title: Option<&str>, code: &str, before: &str| {
        let block = Block {
            line: 1,
            language: "toml".to_owned(),
            title: title.map(str::to_owned),
            code: code.to_owned(),
        };
        let mut shown = vec![toml::from_str(before).unwrap_or_default()];
        check(&block, &mut shown).is_err()
    };
    let script = "name = 'hello'\ncrons = ['0 3 * * *']";
    assert!(!refused(Some("hello/script.toml"), script, ""));
    assert!(refused(Some("capsid.toml"), script, ""));
    assert!(!refused(None, "crons = ['0 3 * * *']", ""));
    assert!(refused(None, "replicass = 2", ""));
    assert!(refused(None, "replicas = 100000", ""));

    let part = "[disruption]\nledger = 'orders'";
    assert!(refused(None, part, ""));
    assert!(!refused(
        None,
        part,
        "ledgers = [{ name = 'orders', access = 'append' }]"
    ));
    let hosts = "name = 'x'\n[[host]]\nname = 'a'\nssh = 'root@a.example'\naddress = '10.0.0.1'\nrole = 'controller'";
    let worker =
        "[[host]]\nname = 'b'\nssh = 'root@b.example'\naddress = '10.0.0.2'\nrole = 'worker'";
    assert!(!refused(None, worker, hosts));
    assert!(!refused(
        None,
        "packages = ['jq']",
        "[environment]\nname = 'x'\nimage = 'a.example/x:1'"
    ));
    assert!(!refused(
        None,
        "bundles = [{ bundle = \"BUNDLE_ID\", target = '/app' }]",
        ""
    ));
}
