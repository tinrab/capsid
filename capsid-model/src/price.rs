use std::{collections::BTreeMap, fmt, str::FromStr};

use serde::{Deserialize, Serialize};

use crate::{
    ProjectId,
    error::{Error, Result},
    time::UnixMillis,
    usage::{Item, MILLI},
};

// An amount has this many decimal places.
const PLACES: usize = 12;

const ONE: u128 = 1_000_000_000_000;

const MILLION: u128 = 1_000_000;

// The most one unit of a meter costs.
const MAX_PRICE: u128 = MILLION * ONE;

// The prices one project or the cluster sets, the replaced ones included.
pub const MAX_PRICES: u64 = 1_000;

// An amount in a currency that Capsid does not know, kept as a whole number of
// its 10^-12 parts and written as a decimal, such as `0.0011`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(try_from = "String", into = "String")]
pub struct Money(u128);

impl Money {
    pub fn whole(amount: u64) -> Self {
        Self(u128::from(amount) * ONE)
    }

    pub fn parts(self) -> u128 {
        self.0
    }
}

impl FromStr for Money {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let invalid = || {
            Error::invalid(format!(
                "an amount is a decimal with at most {PLACES} places, such as 0.0011"
            ))
        };
        let (whole, fraction) = value.split_once('.').unwrap_or((value, "0"));
        let digits =
            |part: &str| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit());
        if !digits(whole) || !digits(fraction) || fraction.len() > PLACES {
            return Err(invalid());
        }

        let whole: u128 = whole
            .parse()
            .map_err(|error| invalid().with_source(error))?;
        let fraction: u128 = format!("{fraction:0<PLACES$}")
            .parse()
            .map_err(|error| invalid().with_source(error))?;
        whole
            .checked_mul(ONE)
            .and_then(|whole| whole.checked_add(fraction))
            .map(Self)
            .ok_or_else(invalid)
    }
}

impl TryFrom<String> for Money {
    type Error = Error;

    fn try_from(value: String) -> Result<Self> {
        value.parse()
    }
}

impl From<Money> for String {
    fn from(value: Money) -> Self {
        value.to_string()
    }
}

impl fmt::Display for Money {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let fraction = format!("{:0PLACES$}", self.0 % ONE);
        let fraction = fraction.trim_end_matches('0');
        write!(formatter, "{}", self.0 / ONE)?;
        if !fraction.is_empty() {
            write!(formatter, ".{fraction}")?;
        }
        Ok(())
    }
}

// Adds up priced amounts and rounds once, at the end.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Cost(u128);

impl Cost {
    pub fn add(&mut self, milli: u64, price: Money) {
        self.0 = self
            .0
            .saturating_add(u128::from(milli).saturating_mul(price.0));
    }

    pub fn money(self) -> Money {
        Money(self.0 / u128::from(MILLI))
    }
}

// What one unit of an item costs from an hour on. `None` takes the price of the
// project above.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Price {
    pub item: Item,

    pub from: UnixMillis,

    pub price: Option<Money>,
}

// An item's new price, written `ITEM=AMOUNT` or `ITEM=inherit`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Change {
    pub item: Item,

    pub price: Option<Money>,
}

impl FromStr for Change {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let (item, price) = value.split_once('=').ok_or_else(|| {
            Error::invalid("a price is ITEM=AMOUNT, such as gpu_seconds.h100-80gb=0.0011")
        })?;
        let price: Option<Money> = match price {
            "inherit" => None,
            price => Some(price.parse()?),
        };
        if price.is_some_and(|price| price.0 > MAX_PRICE) {
            return Err(Error::invalid("a price is at most 1000000"));
        }
        Ok(Self {
            item: item.parse()?,
            price,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SetRequest {
    // The project that pays them; the whole cluster without one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,

    // The current hour without one. An hour that is closed keeps its prices.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<UnixMillis>,

    pub prices: Vec<Change>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct ListQuery {
    pub project: Option<String>,
}

// The prices that one project, or the cluster, sets.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Level {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<ProjectId>,

    pub prices: Vec<Price>,
}

// What a project pays: its own prices first, then those of each project above,
// then the cluster's.
#[derive(Debug, Clone, Default)]
pub struct List {
    levels: Vec<BTreeMap<Item, BTreeMap<UnixMillis, Option<Money>>>>,
}

impl List {
    // The levels from the project up.
    pub fn new(levels: Vec<Level>) -> Self {
        Self {
            levels: levels
                .into_iter()
                .map(|level| {
                    let mut items = BTreeMap::<Item, BTreeMap<_, _>>::new();
                    for price in level.prices {
                        items
                            .entry(price.item)
                            .or_default()
                            .insert(price.from, price.price);
                    }
                    items
                })
                .filter(|items: &BTreeMap<_, _>| !items.is_empty())
                .collect(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.levels.is_empty()
    }

    // What the item cost in the hour. In each level, the price of a GPU's kind
    // goes before the price of any GPU.
    pub fn price(&self, item: &Item, hour: UnixMillis) -> Option<Money> {
        let any = Item {
            meter: item.meter,
            gpu: None,
        };
        self.levels.iter().find_map(|level| {
            [item, &any].into_iter().find_map(|item| {
                let (_, price) = level.get(item)?.range(..=hour).next_back()?;
                *price
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::{testing::Result, units::HOUR_MS};

    use super::*;
    use crate::usage::Meter;

    fn price(item: &str, hour: u64, price: Option<&str>) -> Result<Price> {
        Ok(Price {
            item: item.parse()?,
            from: UnixMillis::from_ms(hour * HOUR_MS),
            price: price.map(str::parse).transpose()?,
        })
    }

    #[test]
    fn test_amounts_are_decimals_of_twelve_places() -> Result {
        for text in ["0", "12", "0.0011", "3.000000000001"] {
            assert_eq!(text.parse::<Money>()?.to_string(), text);
        }

        assert_eq!("1.50".parse::<Money>()?.to_string(), "1.5");
        for text in ["", ".5", "1.", "-1", "1e3", "0.0000000000001"] {
            assert!(text.parse::<Money>().is_err(), "{text}");
        }
        Ok(())
    }

    #[test]
    fn test_costs_round_once_at_the_end() -> Result {
        let mut cost = Cost::default();
        for _ in 0..1_000 {
            cost.add(1, "0.000000000001".parse()?);
        }

        assert_eq!(cost.money().to_string(), "0.000000000001");
        Ok(())
    }

    #[test]
    fn test_the_nearest_level_and_the_kind_set_the_price() -> Result {
        let list = List::new(vec![
            Level {
                project: None,
                prices: vec![
                    price("gpu_seconds", 10, Some("2"))?,
                    price("gpu_seconds.h100-80gb", 10, Some("5"))?,
                    price("gpu_seconds.h100-80gb", 20, None)?,
                ],
            },
            Level {
                project: None,
                prices: vec![
                    price("gpu_seconds", 0, Some("1"))?,
                    price("vcpu_seconds", 0, Some("0.1"))?,
                ],
            },
        ]);
        let at = |item: &str, hour: u64| -> Result<Option<String>> {
            Ok(list
                .price(&item.parse()?, UnixMillis::from_ms(hour * HOUR_MS))
                .map(|price| price.to_string()))
        };
        assert_eq!(at("gpu_seconds.h100-80gb", 5)?.as_deref(), Some("1"));
        assert_eq!(at("gpu_seconds.h100-80gb", 10)?.as_deref(), Some("5"));
        assert_eq!(at("gpu_seconds.l4-24gb", 10)?.as_deref(), Some("2"));
        assert_eq!(at("gpu_seconds.h100-80gb", 25)?.as_deref(), Some("2"));
        assert_eq!(at("vcpu_seconds", 25)?.as_deref(), Some("0.1"));
        assert_eq!(at("disk_mib_seconds", 25)?, None);
        assert!("vcpu_seconds.h100-80gb".parse::<Item>().is_err());
        assert_eq!("gpu_seconds".parse::<Item>()?.meter, Meter::GpuSeconds);
        Ok(())
    }
}
