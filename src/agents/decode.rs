//! Tolerant field decoders for the small structs records and events are decoded into: a
//! field that does not fit never drops the record around it
//! (docs/architecture.md#decoding-agent-records).

use serde::de::value::{Error as ValueError, MapAccessDeserializer};
use serde::de::{
    self, DeserializeOwned, DeserializeSeed, IgnoredAny, IntoDeserializer, MapAccess, SeqAccess,
    Visitor,
};
use serde::{Deserialize, Deserializer, forward_to_deserialize_any};
use std::fmt;
use std::marker::PhantomData;

/// Message content: a string, blocks, or something this version cannot read whole.
#[derive(Debug, PartialEq)]
pub enum Content<B> {
    Text(String),
    /// Blocks, every one read.
    Blocks(Vec<B>),
    /// A shape this version does not know, or blocks it could not all read, with the
    /// blocks it could. The rest may hold anything, tool calls included, so such content
    /// never starts or ends a turn.
    Unknown(Vec<B>),
}

impl<B> Content<B> {
    /// The blocks read, for display; a string has none.
    pub fn blocks(&self) -> &[B] {
        match self {
            Content::Text(_) => &[],
            Content::Blocks(b) | Content::Unknown(b) => b,
        }
    }
}

impl<B> Default for Content<B> {
    fn default() -> Self {
        Content::Blocks(Vec::new())
    }
}

impl<'de, B: DeserializeOwned> Deserialize<'de> for Content<B> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_any(ContentVisitor(PhantomData))
    }
}

/// A field that is `null` or does not fit reads as its default.
pub fn or_default<'de, D: Deserializer<'de>, T: DeserializeOwned + Default>(
    d: D,
) -> Result<T, D::Error> {
    Ok(SafeSeed(PhantomData::<T>)
        .deserialize(d)?
        .unwrap_or_default())
}

/// The entries of a list that decode: one odd entry does not fail the whole list, and a
/// value other than an array has none.
pub fn entries<'de, D: Deserializer<'de>, T: DeserializeOwned>(d: D) -> Result<Vec<T>, D::Error> {
    Ok(read_entries(d)?.0)
}

/// The entries of a list that decode, and whether that is every one of them (`false` for
/// a value other than an array too).
pub fn read_entries<'de, D: Deserializer<'de>, T: DeserializeOwned>(
    d: D,
) -> Result<(Vec<T>, bool), D::Error> {
    d.deserialize_any(EntriesVisitor(PhantomData))
}

struct ContentVisitor<B>(PhantomData<B>);

impl<'de, B: DeserializeOwned> Visitor<'de> for ContentVisitor<B> {
    type Value = Content<B>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a string, an array of content blocks, or any JSON value")
    }

    fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
        Ok(Content::Text(v.to_owned()))
    }

    fn visit_string<E: de::Error>(self, v: String) -> Result<Self::Value, E> {
        Ok(Content::Text(v))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> Result<Self::Value, A::Error> {
        Ok(match decode_seq(seq)? {
            (blocks, true) => Content::Blocks(blocks),
            (blocks, false) => Content::Unknown(blocks),
        })
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
        Ok(Content::Unknown(Vec::new()))
    }

    fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self::Value, E> {
        Ok(Content::Unknown(Vec::new()))
    }

    fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self::Value, E> {
        Ok(Content::Unknown(Vec::new()))
    }

    fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self::Value, E> {
        Ok(Content::Unknown(Vec::new()))
    }

    fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self::Value, E> {
        Ok(Content::Unknown(Vec::new()))
    }

    fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
        Ok(Content::Unknown(Vec::new()))
    }

    fn visit_none<E: de::Error>(self) -> Result<Self::Value, E> {
        Ok(Content::Unknown(Vec::new()))
    }

    fn visit_some<D: Deserializer<'de>>(self, d: D) -> Result<Self::Value, D::Error> {
        d.deserialize_any(self)
    }
}

struct EntriesVisitor<T>(PhantomData<T>);

impl<'de, T: DeserializeOwned> Visitor<'de> for EntriesVisitor<T> {
    type Value = (Vec<T>, bool);

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an array or any JSON value")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> Result<Self::Value, A::Error> {
        decode_seq(seq)
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
        Ok((Vec::new(), false))
    }

    fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self::Value, E> {
        Ok((Vec::new(), false))
    }

    fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self::Value, E> {
        Ok((Vec::new(), false))
    }

    fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self::Value, E> {
        Ok((Vec::new(), false))
    }

    fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self::Value, E> {
        Ok((Vec::new(), false))
    }

    fn visit_str<E: de::Error>(self, _: &str) -> Result<Self::Value, E> {
        Ok((Vec::new(), false))
    }

    fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
        Ok((Vec::new(), false))
    }

    fn visit_none<E: de::Error>(self) -> Result<Self::Value, E> {
        Ok((Vec::new(), false))
    }

    fn visit_some<D: Deserializer<'de>>(self, d: D) -> Result<Self::Value, D::Error> {
        d.deserialize_any(self)
    }
}

fn decode_seq<'de, A, T>(mut seq: A) -> Result<(Vec<T>, bool), A::Error>
where
    A: SeqAccess<'de>,
    T: DeserializeOwned,
{
    let mut out = Vec::with_capacity(seq.size_hint().unwrap_or(0));
    let mut whole = true;
    while let Some(item) = seq.next_element_seed(SafeSeed(PhantomData::<T>))? {
        match item {
            Ok(t) => out.push(t),
            Err(e) => {
                tracing::warn!("skipped a list entry: {e}");
                whole = false;
            }
        }
    }
    Ok((out, whole))
}

/// Runs `S` against the next JSON value while guaranteeing the value is completely consumed
/// on type mismatch, so the parent stream cursor stays aligned on both `&str` and `&Value`
/// deserializers. Real syntax/IO errors propagate as `D::Error`; schema mismatches return
/// `Ok(Err(ValueError))`.
struct SafeSeed<S>(S);

impl<'de, S: DeserializeSeed<'de>> DeserializeSeed<'de> for SafeSeed<S> {
    type Value = Result<S::Value, ValueError>;

    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<Self::Value, D::Error> {
        d.deserialize_any(SafeVisitor(self.0))
    }
}

struct SafeVisitor<S>(S);

impl<'de, S: DeserializeSeed<'de>> Visitor<'de> for SafeVisitor<S> {
    type Value = Result<S::Value, ValueError>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("any JSON value")
    }

    fn visit_bool<E: de::Error>(self, v: bool) -> Result<Self::Value, E> {
        Ok(self.0.deserialize(ScalarDeserializer::Bool(v)))
    }

    fn visit_i64<E: de::Error>(self, v: i64) -> Result<Self::Value, E> {
        Ok(self.0.deserialize(ScalarDeserializer::I64(v)))
    }

    fn visit_u64<E: de::Error>(self, v: u64) -> Result<Self::Value, E> {
        Ok(self.0.deserialize(ScalarDeserializer::U64(v)))
    }

    fn visit_f64<E: de::Error>(self, v: f64) -> Result<Self::Value, E> {
        Ok(self.0.deserialize(ScalarDeserializer::F64(v)))
    }

    fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
        Ok(self.0.deserialize(ScalarDeserializer::Str(v)))
    }

    fn visit_string<E: de::Error>(self, v: String) -> Result<Self::Value, E> {
        Ok(self.0.deserialize(ScalarDeserializer::String(v)))
    }

    fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
        Ok(self.0.deserialize(ScalarDeserializer::Null))
    }

    fn visit_none<E: de::Error>(self) -> Result<Self::Value, E> {
        Ok(self.0.deserialize(ScalarDeserializer::Null))
    }

    fn visit_some<D: Deserializer<'de>>(self, d: D) -> Result<Self::Value, D::Error> {
        d.deserialize_any(self)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        let mut safe = SafeSeqAccess {
            inner: &mut seq,
            syntax_err: None,
        };
        let res = self.0.deserialize(SeqDeserializer(&mut safe));
        if let Some(err) = safe.syntax_err {
            return Err(err);
        }
        while seq.next_element::<IgnoredAny>()?.is_some() {}
        Ok(res)
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut safe = SafeMapAccess {
            inner: &mut map,
            pending_value: false,
            syntax_err: None,
        };
        let res = self.0.deserialize(MapDeserializer(&mut safe));
        if let Some(err) = safe.syntax_err {
            return Err(err);
        }
        if safe.pending_value {
            let _ = map.next_value::<IgnoredAny>()?;
        }
        while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
        Ok(res)
    }
}

struct SafeSeqAccess<'a, A, E> {
    inner: &'a mut A,
    syntax_err: Option<E>,
}

impl<'de, A: SeqAccess<'de>> SeqAccess<'de> for &mut SafeSeqAccess<'_, A, A::Error> {
    type Error = ValueError;

    fn next_element_seed<T: DeserializeSeed<'de>>(
        &mut self,
        seed: T,
    ) -> Result<Option<T::Value>, Self::Error> {
        match self.inner.next_element_seed(SafeSeed(seed)) {
            Ok(Some(Ok(v))) => Ok(Some(v)),
            Ok(Some(Err(e))) => Err(e),
            Ok(None) => Ok(None),
            Err(e) => {
                let msg = e.to_string();
                self.syntax_err = Some(e);
                Err(de::Error::custom(msg))
            }
        }
    }

    fn size_hint(&self) -> Option<usize> {
        self.inner.size_hint()
    }
}

struct SafeMapAccess<'a, A, E> {
    inner: &'a mut A,
    pending_value: bool,
    syntax_err: Option<E>,
}

impl<'de, A: MapAccess<'de>> MapAccess<'de> for &mut SafeMapAccess<'_, A, A::Error> {
    type Error = ValueError;

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, Self::Error> {
        match self.inner.next_key_seed(SafeSeed(seed)) {
            Ok(Some(Ok(k))) => {
                self.pending_value = true;
                Ok(Some(k))
            }
            Ok(Some(Err(e))) => {
                self.pending_value = true;
                Err(e)
            }
            Ok(None) => Ok(None),
            Err(e) => {
                let msg = e.to_string();
                self.syntax_err = Some(e);
                Err(de::Error::custom(msg))
            }
        }
    }

    fn next_value_seed<V: DeserializeSeed<'de>>(
        &mut self,
        seed: V,
    ) -> Result<V::Value, Self::Error> {
        self.pending_value = false;
        match self.inner.next_value_seed(SafeSeed(seed)) {
            Ok(Ok(v)) => Ok(v),
            Ok(Err(e)) => Err(e),
            Err(e) => {
                let msg = e.to_string();
                self.syntax_err = Some(e);
                Err(de::Error::custom(msg))
            }
        }
    }

    fn size_hint(&self) -> Option<usize> {
        self.inner.size_hint()
    }
}

enum ScalarDeserializer<'a> {
    Null,
    Bool(bool),
    I64(i64),
    U64(u64),
    F64(f64),
    Str(&'a str),
    String(String),
}

impl<'de> Deserializer<'de> for ScalarDeserializer<'_> {
    type Error = ValueError;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        match self {
            ScalarDeserializer::Null => visitor.visit_unit(),
            ScalarDeserializer::Bool(v) => visitor.visit_bool(v),
            ScalarDeserializer::I64(v) => visitor.visit_i64(v),
            ScalarDeserializer::U64(v) => visitor.visit_u64(v),
            ScalarDeserializer::F64(v) => visitor.visit_f64(v),
            ScalarDeserializer::Str(v) => visitor.visit_str(v),
            ScalarDeserializer::String(v) => visitor.visit_string(v),
        }
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        match self {
            ScalarDeserializer::Null => visitor.visit_none(),
            other => visitor.visit_some(other),
        }
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_enum<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        match self {
            ScalarDeserializer::Str(v) => visitor.visit_enum(v.into_deserializer()),
            ScalarDeserializer::String(v) => visitor.visit_enum(v.into_deserializer()),
            other => other.deserialize_any(visitor),
        }
    }

    fn deserialize_ignored_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        visitor.visit_unit()
    }

    forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
        bytes byte_buf unit unit_struct seq tuple tuple_struct map struct identifier
    }
}

struct SeqDeserializer<'a, 'b, A, E>(&'a mut SafeSeqAccess<'b, A, E>);

impl<'de, A: SeqAccess<'de>> Deserializer<'de> for SeqDeserializer<'_, '_, A, A::Error> {
    type Error = ValueError;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        visitor.visit_seq(self.0)
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        visitor.visit_some(self)
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_ignored_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        // SafeVisitor::visit_seq drains any remaining elements natively with IgnoredAny.
        visitor.visit_unit()
    }

    forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
        bytes byte_buf unit unit_struct seq tuple tuple_struct map struct enum identifier
    }
}

struct MapDeserializer<'a, 'b, A, E>(&'a mut SafeMapAccess<'b, A, E>);

impl<'de, A: MapAccess<'de>> Deserializer<'de> for MapDeserializer<'_, '_, A, A::Error> {
    type Error = ValueError;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        visitor.visit_map(self.0)
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        visitor.visit_some(self)
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_enum<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        visitor.visit_enum(MapAccessDeserializer::new(self.0))
    }

    fn deserialize_ignored_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        // SafeVisitor::visit_map drains any remaining entries natively with IgnoredAny.
        visitor.visit_unit()
    }

    forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
        bytes byte_buf unit unit_struct seq tuple tuple_struct map struct identifier
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    #[derive(Debug, Default, PartialEq, Deserialize)]
    #[serde(rename_all = "snake_case")]
    enum Kind {
        Alpha,
        Beta,
        #[default]
        #[serde(other)]
        Other,
    }

    #[derive(Debug, PartialEq, Deserialize)]
    struct StrictItem {
        id: String,
        #[serde(default, deserialize_with = "or_default")]
        count: i64,
    }

    #[derive(Debug, PartialEq, Deserialize)]
    #[serde(tag = "type", rename_all = "snake_case")]
    enum TestBlock {
        Text {
            text: String,
        },
        #[serde(other)]
        Other,
    }

    #[derive(Debug, PartialEq, Deserialize)]
    struct Record {
        #[serde(default, deserialize_with = "or_default")]
        flag: bool,
        #[serde(default, deserialize_with = "or_default")]
        num: Option<i64>,
        #[serde(default, deserialize_with = "or_default")]
        name: Option<String>,
        #[serde(default, deserialize_with = "or_default")]
        kind: Kind,
        #[serde(default, deserialize_with = "or_default")]
        strict: Option<StrictItem>,
        #[serde(default, deserialize_with = "entries")]
        items: Vec<StrictItem>,
        #[serde(default)]
        content: Content<TestBlock>,
        #[serde(default, deserialize_with = "or_default")]
        tail: String,
    }

    /// Decode `json_str` via both `&str` and `&Value` and assert identical results.
    fn decode_both<T: DeserializeOwned + PartialEq + fmt::Debug>(json_str: &str) -> T {
        let from_str: T = serde_json::from_str(json_str).expect("from_str should succeed");
        let val: Value = serde_json::from_str(json_str).expect("valid json");
        let from_val = T::deserialize(&val).expect("from_value should succeed");
        assert_eq!(from_str, from_val, "mismatch between &str and &Value");
        from_str
    }

    #[test]
    fn or_default_tolerates_mismatched_scalars_and_nested_values() {
        let rec: Record = decode_both(
            r#"{
                "flag": {"nested": [1, 2, {"deep": true}]},
                "num": ["not", "an", "int"],
                "name": {"a": 1, "b": "two"},
                "kind": [99],
                "strict": {"id": [1, 2, 3], "extra": {"k": "v"}},
                "tail": "preserved"
            }"#,
        );
        assert!(!rec.flag);
        assert_eq!(rec.num, None);
        assert_eq!(rec.name, None);
        assert_eq!(rec.kind, Kind::Other);
        assert_eq!(rec.strict, None);
        assert_eq!(rec.tail, "preserved");

        let valid: Record = decode_both(
            r#"{
                "flag": true,
                "num": -42,
                "name": "ok",
                "kind": "beta",
                "strict": {"id": "s1", "count": 7},
                "tail": "end"
            }"#,
        );
        assert!(valid.flag);
        assert_eq!(valid.num, Some(-42));
        assert_eq!(valid.name.as_deref(), Some("ok"));
        assert_eq!(valid.kind, Kind::Beta);
        assert_eq!(
            valid.strict,
            Some(StrictItem {
                id: "s1".into(),
                count: 7,
            })
        );
        assert_eq!(valid.tail, "end");
    }

    #[test]
    fn entries_skip_malformed_elements_mid_array() {
        let rec: Record = decode_both(
            r#"{
                "items": [
                    {"id": "first", "count": 1},
                    42,
                    "bad",
                    [1, 2, 3],
                    {"id": {"not": "a string"}, "extra": [true, false]},
                    {"missing_id": "x"},
                    {"id": "second", "count": "bad_count"}
                ],
                "tail": "after_items"
            }"#,
        );
        assert_eq!(
            rec.items,
            vec![
                StrictItem {
                    id: "first".into(),
                    count: 1,
                },
                StrictItem {
                    id: "second".into(),
                    count: 0,
                },
            ]
        );
        assert_eq!(rec.tail, "after_items");

        // Non-array values drain cleanly and produce an empty list.
        let non_array: Record =
            decode_both(r#"{"items": {"unexpected": [1, 2]}, "tail": "after_obj"}"#);
        assert!(non_array.items.is_empty());
        assert_eq!(non_array.tail, "after_obj");
    }

    #[test]
    fn content_preserves_text_blocks_and_unknown_semantics() {
        let text: Record = decode_both(r#"{"content": "hello", "tail": "t1"}"#);
        assert_eq!(text.content, Content::Text("hello".into()));
        assert_eq!(text.tail, "t1");

        let blocks: Record = decode_both(
            r#"{"content": [{"type": "text", "text": "a"}, {"type": "future", "x": 1}], "tail": "t2"}"#,
        );
        assert_eq!(
            blocks.content,
            Content::Blocks(vec![TestBlock::Text { text: "a".into() }, TestBlock::Other])
        );
        assert_eq!(blocks.tail, "t2");

        // Partial array: valid blocks kept, marked Unknown.
        let partial: Record = decode_both(
            r#"{"content": [{"type": "text", "text": "ok"}, 42, {"type": "text", "text": [1, 2]}], "tail": "t3"}"#,
        );
        assert_eq!(
            partial.content,
            Content::Unknown(vec![TestBlock::Text { text: "ok".into() }])
        );
        assert_eq!(partial.tail, "t3");

        // Non-string/non-array object drains cleanly and is Unknown.
        let obj: Record =
            decode_both(r#"{"content": {"kind": "future", "nested": [1, 2]}, "tail": "t4"}"#);
        assert_eq!(obj.content, Content::Unknown(Vec::new()));
        assert_eq!(obj.tail, "t4");

        // Syntax error inside an array must still fail deserialization rather than silently succeed.
        assert!(serde_json::from_str::<Record>(r#"{"items": [{"id": "a"}, broken]}"#).is_err());
    }
}
