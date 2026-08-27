use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Hash, Eq, PartialEq)]
pub struct EstacionId(pub u32);

impl<'de> Deserialize<'de> for EstacionId {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> serde::de::Visitor<'de> for V {
            type Value = EstacionId;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                write!(f, "u32 o string numérico")
            }
            fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<EstacionId, E> {
                Ok(EstacionId(v as u32))
            }
            fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<EstacionId, E> {
                v.parse::<u32>().map(EstacionId).map_err(E::custom)
            }
        }
        d.deserialize_any(V)
    }
}
