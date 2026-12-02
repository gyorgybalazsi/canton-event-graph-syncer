use rust_decimal::prelude::FromPrimitive;
/// Rust equivalents for Daml built-in types as structs
use std::fmt;
use std::fmt::Display;

pub trait DamlValue {} // Marker trait for all Daml value types

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, serde::Serialize)]
pub struct DamlInt {
    value: i64,
}

impl DamlInt {
    pub fn new(value: i64) -> Self {
        DamlInt { value }
    }
    pub fn value(&self) -> i64 {
        self.value
    }
}

impl DamlValue for DamlInt {}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, serde::Serialize)]
pub struct DamlText {
    value: String,
}

impl DamlText {
    pub fn new(value: impl Into<String>) -> Self {
        DamlText {
            value: value.into(),
        }
    }
    pub fn value(&self) -> &str {
        &self.value
    }
}

impl DamlValue for DamlText {}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, serde::Serialize)]
pub struct DamlBool {
    value: bool,
}

impl DamlBool {
    pub fn new(value: bool) -> Self {
        DamlBool { value }
    }
    pub fn value(&self) -> bool {
        self.value
    }
}

impl DamlValue for DamlBool {}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, serde::Serialize)]
pub struct DamlDate {
    pub value: chrono::NaiveDate,
}

impl DamlDate {
    pub fn new(value: chrono::NaiveDate) -> Self {
        DamlDate { value }
    }
    pub fn value(&self) -> &chrono::NaiveDate {
        &self.value
    }
}

impl DamlValue for DamlDate {}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, serde::Serialize)]
pub struct DamlTime {
    pub value: chrono::NaiveTime,
}

impl DamlTime {
    pub fn new(value: chrono::NaiveTime) -> Self {
        DamlTime { value }
    }
    pub fn value(&self) -> &chrono::NaiveTime {
        &self.value
    }
}

impl DamlValue for DamlTime {}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, serde::Serialize)]
pub struct DamlTimestamp {
    pub value: chrono::DateTime<chrono::Utc>,
}

impl DamlTimestamp {
    pub fn new(value: chrono::DateTime<chrono::Utc>) -> Self {
        DamlTimestamp { value }
    }
    pub fn value(&self) -> &chrono::DateTime<chrono::Utc> {
        &self.value
    }
}

impl DamlValue for DamlTimestamp {}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, serde::Serialize)]
pub struct DamlUnit {
    pub value: (),
}

impl Default for DamlUnit {
    fn default() -> Self {
        Self::new()
    }
}

impl DamlUnit {
    pub fn new() -> Self {
        DamlUnit { value: () }
    }
    pub fn value(&self) -> &() {
        &self.value
    }
}

impl DamlValue for DamlUnit {}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, serde::Serialize)]
pub struct DamlList<T> {
    pub value: Vec<T>,
}

impl<T: DamlValue> DamlList<T> {
    pub fn new(value: Vec<T>) -> Self {
        DamlList { value }
    }
    pub fn value(&self) -> &Vec<T> {
        &self.value
    }
}

impl<T: DamlValue> DamlValue for DamlList<T> {}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, serde::Serialize)]
pub struct DamlOptional<T> {
    pub value: Option<T>,
}

impl<T> DamlOptional<T> {
    pub fn new(value: Option<T>) -> Self {
        DamlOptional { value }
    }
    pub fn value(&self) -> &Option<T> {
        &self.value
    }
}

impl<T: DamlValue> DamlValue for DamlOptional<T> {}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, serde::Serialize)]
pub struct DamlMap<K, V> {
    pub value: std::collections::BTreeMap<K, V>,
}

impl<K: DamlValue, V: DamlValue> DamlMap<K, V> {
    pub fn new(value: std::collections::BTreeMap<K, V>) -> Self {
        DamlMap { value }
    }
    pub fn value(&self) -> &std::collections::BTreeMap<K, V> {
        &self.value
    }
}

impl<K: DamlValue, V: DamlValue> DamlValue for DamlMap<K, V> {}

// TODO String key is ok?
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, serde::Serialize)]
pub struct DamlTextMap<V> {
    pub value: std::collections::BTreeMap<String, V>,
}

impl<V: DamlValue> DamlTextMap<V> {
    pub fn new(value: std::collections::BTreeMap<String, V>) -> Self {
        DamlTextMap { value }
    }
    pub fn value(&self) -> &std::collections::BTreeMap<String, V> {
        &self.value
    }
}

impl<V: DamlValue> DamlValue for DamlTextMap<V> {}

#[derive(Debug, Eq, PartialEq, PartialOrd, Ord, Clone, serde::Serialize)]
pub struct DamlParty {
    pub party_id: String,
}

impl Display for DamlParty {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.party_id)
    }
}

impl DamlParty {
    pub fn new(party: impl Into<String>) -> Self {
        Self {
            party_id: party.into(),
        }
    }

    pub fn as_str(&self) -> &str {
        self.party_id.as_str()
    }
}

impl DamlValue for DamlParty {}

#[derive(Debug, Eq, PartialEq, PartialOrd, Ord, Clone, serde::Serialize)]
pub struct DamlContractId {
    pub contract_id: String,
}

impl DamlContractId {
    pub fn new(contract_id: impl Into<String>) -> Self {
        Self {
            contract_id: contract_id.into(),
        }
    }

    pub fn as_str(&self) -> &str {
        self.contract_id.as_str()
    }
}

impl DamlValue for DamlContractId {}

#[derive(Debug, Eq, PartialEq, PartialOrd, Ord, Clone, serde::Serialize)]
pub struct DamlDecimal {
    pub value: rust_decimal::Decimal,
}

impl DamlDecimal {
    /// Converts an `f64`, rounded to Daml's `Decimal` scale of 10.
    ///
    /// `f64` can't represent most decimal fractions exactly; prefer
    /// [`DamlDecimal::from_decimal`] or parsing a string (`"12.34".parse()`).
    ///
    /// # Panics
    ///
    /// If `value` is NaN, infinite, or too large for `rust_decimal::Decimal`.
    pub fn new(value: f64) -> Self {
        DamlDecimal {
            value: rust_decimal::Decimal::from_f64(value)
                .expect("DamlDecimal::new: value is NaN, infinite or out of range")
                .round_dp(10),
        }
    }

    /// Wraps a decimal exactly, without rounding.
    pub fn from_decimal(value: rust_decimal::Decimal) -> Self {
        DamlDecimal { value }
    }
}

/// Parses a Daml numeric string (as the Ledger API sends it) into a
/// `rust_decimal::Decimal` without losing anything.
///
/// A Daml `Numeric` holds up to 38 significant digits, `rust_decimal` about 28.
/// Plain parsing rounds the excess digits away and still succeeds; this
/// returns an error instead. Trailing fractional zeros don't count, so
/// `"1.5000000000000000000000000000000000000"` (a `Numeric 37`) parses.
pub fn parse_decimal_exact(s: &str) -> Result<rust_decimal::Decimal, rust_decimal::Error> {
    rust_decimal::Decimal::from_str_exact(s).or_else(|e| {
        let trimmed = match s.contains('.') {
            true => s.trim_end_matches('0').trim_end_matches('.'),
            false => return Err(e),
        };
        rust_decimal::Decimal::from_str_exact(trimmed)
    })
}

/// The number of digits after the decimal point in a numeric string.
pub(crate) fn fraction_digits(s: &str) -> u32 {
    s.split_once('.').map_or(0, |(_, f)| f.len() as u32)
}

impl std::str::FromStr for DamlDecimal {
    type Err = rust_decimal::Error;

    /// Parses a Daml numeric string without going through `f64`. Fails for
    /// values `rust_decimal` can't hold exactly (see [`parse_decimal_exact`]).
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        parse_decimal_exact(s).map(DamlDecimal::from_decimal)
    }
}

impl fmt::Display for DamlDecimal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.value)
    }
}

impl DamlValue for DamlDecimal {}

#[derive(Clone, Debug, PartialEq, serde::Serialize)]
pub struct NumericScale(pub u32);

#[derive(Clone, Debug, PartialEq, serde::Serialize)]
pub struct DamlNumeric {
    pub value: rust_decimal::Decimal,
    pub scale: NumericScale,
}

impl DamlNumeric {
    pub fn from_numeric(value: rust_decimal::Decimal, scale: NumericScale) -> Self {
        let scaled_value = value.round_dp(scale.0);
        DamlNumeric {
            value: scaled_value,
            scale,
        }
    }

    pub fn new(value: f64, scale: NumericScale) -> Self {
        DamlNumeric::from_numeric(
            rust_decimal::Decimal::from_f64(value)
                .unwrap()
                .round_dp(scale.0),
            scale,
        )
    }
}

impl fmt::Display for DamlNumeric {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} (scale: {})", self.value, self.scale.0)
    }
}

impl DamlValue for DamlNumeric {}
