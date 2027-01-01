// SPDX-License-Identifier: MIT OR Apache-2.0
//! The record of one key: its name, its deadline, its value, and the form in which the value is kept. The
//! files of a snapshot are made of such records, and a primary sends them to its replicas.
//!
//! ## The layout
//!
//! `[type u8][form u8][has a deadline u8][deadline u64][key][value]`, without the deadline if there is none.
//!
//! All numbers are little-endian. A byte string, like the key, is its length as a u32 and then its bytes. The
//! value of a string is one byte string, and for an integer that is its decimal digits. The value of a
//! collection is the number of its elements as a u32 and then the elements: a byte string each in a list or a
//! set, the field and its value in a hash, the member and its score (f64) in a sorted set. If fields of a hash
//! have deadlines (#408), `[field][deadline u64]` for each of them follows, after their number.
//!
//! ## The form of a collection
//!
//! `OBJECT ENCODING` tells in which form a collection is kept, and that is more than its size: one that has
//! grown stays in the large form when it shrinks. So the record says which form it is, and the decoder gives
//! the collection this form first and fills it then. The other way round would take forever: for every element
//! that comes in, the small form looks at all that it has already.
//!
//! ## Large collections
//!
//! [`write_entry`] and [`RecordHead`] go from element to element and keep none of them. So a snapshot of a
//! large collection does not need room for a second one, neither when it is written nor when it is read.
//!
//! ## Why there is no serde in here
//!
//! A fixed layout is smaller and easier to check. The decoder never panics. For anything that is cut off, too
//! long or unknown it says `None`.

use std::borrow::Cow;
use std::io::{self, Write};

use ironcache_storage::{
    DataType, Encoding, EncodingThresholds, HashValue, ListValue, SetValue, UnixMillis, ZSetValue,
};
use ironcache_store::kvobj::{CollVal, HashVal, ListVal, SetVal, ValueRepr, ZSetVal};
use ironcache_store::{Entry, KvObj};

/// The data-type wire tags (one byte). A stable on-wire enum, decoupled from the in-memory
/// [`DataType`] discriminant so a reorder of that enum never silently changes the wire.
mod type_tag {
    pub const STRING: u8 = 0;
    pub const LIST: u8 = 1;
    pub const SET: u8 = 2;
    pub const HASH: u8 = 3;
    pub const ZSET: u8 = 4;
}

/// The encoding wire tags (one byte). A stable on-wire enum, decoupled from the in-memory
/// [`Encoding`] discriminant.
mod enc_tag {
    pub const INT: u8 = 0;
    pub const EMBSTR: u8 = 1;
    pub const RAW: u8 = 2;
    pub const LISTPACK: u8 = 3;
    pub const QUICKLIST: u8 = 4;
    pub const INTSET: u8 = 5;
    pub const HASHTABLE: u8 = 6;
    pub const SKIPLIST: u8 = 7;
    // Hash with per-field TTLs (#408). These codec-internal tags signal that a trailing
    // field-TTL section follows the field/value pairs; OBJECT ENCODING stays listpackex (small)
    // or hashtable (large). An old decoder that lacks these tags rejects the whole record at the
    // enc-tag step (`tag_to_enc` returns None for 8/9), so the extension is backward-safe (a
    // clean decode failure, never a misparse), at the cost of forward-incompatibility (an old
    // replica/binary cannot read a new field-TTL hash).
    pub const LISTPACKEX: u8 = 8;
    pub const HASHTABLEEX: u8 = 9;
}

/// Map an in-memory [`DataType`] to its wire tag.
fn type_to_tag(t: DataType) -> u8 {
    match t {
        // The stream type has no value repr the store materializes yet; map it to STRING so
        // the codec is total. (No snapshot entry is a stream today.)
        DataType::String | DataType::Stream => type_tag::STRING,
        DataType::List => type_tag::LIST,
        DataType::Set => type_tag::SET,
        DataType::Hash => type_tag::HASH,
        DataType::ZSet => type_tag::ZSET,
    }
}

/// Map an in-memory [`Encoding`] to its wire tag.
fn enc_to_tag(e: Encoding) -> u8 {
    match e {
        Encoding::Int => enc_tag::INT,
        Encoding::EmbStr => enc_tag::EMBSTR,
        Encoding::Raw => enc_tag::RAW,
        Encoding::ListPack => enc_tag::LISTPACK,
        // A small hash with field TTLs. The large-with-TTL case has Encoding::HashTable and is
        // tagged HASHTABLEEX directly in the encoder (it cannot be reached through this map).
        Encoding::ListPackEx => enc_tag::LISTPACKEX,
        Encoding::QuickList => enc_tag::QUICKLIST,
        Encoding::IntSet => enc_tag::INTSET,
        Encoding::HashTable => enc_tag::HASHTABLE,
        Encoding::SkipList => enc_tag::SKIPLIST,
    }
}

/// Map a wire encoding tag back to an [`Encoding`], or `None` for an unknown tag.
fn tag_to_enc(tag: u8) -> Option<Encoding> {
    Some(match tag {
        enc_tag::INT => Encoding::Int,
        enc_tag::EMBSTR => Encoding::EmbStr,
        enc_tag::RAW => Encoding::Raw,
        enc_tag::LISTPACK => Encoding::ListPack,
        enc_tag::QUICKLIST => Encoding::QuickList,
        enc_tag::INTSET => Encoding::IntSet,
        enc_tag::SKIPLIST => Encoding::SkipList,
        // Hash-with-field-TTL tags map to the OBJECT ENCODING they report: listpackex (small),
        // and hashtable for both the plain and the field-TTL (HASHTABLEEX) large forms. That there
        // is a trailing TTL section is in `RecordHead::has_field_deadlines`.
        enc_tag::LISTPACKEX => Encoding::ListPackEx,
        enc_tag::HASHTABLE | enc_tag::HASHTABLEEX => Encoding::HashTable,
        _ => return None,
    })
}

// ---------------------------------------------------------------------------
// Encode.
// ---------------------------------------------------------------------------

/// What a record says about a key, by reference, so that nothing has to be copied on the way.
struct Record<'a> {
    data_type: DataType,
    encoding: Encoding,
    expire_at: Option<UnixMillis>,
    key: &'a [u8],
    value: Value<'a>,
}

enum Value<'a> {
    String(Cow<'a, [u8]>),
    List(&'a ListVal),
    Hash(&'a HashVal),
    Set(&'a SetVal),
    ZSet(&'a ZSetVal),
}

impl<'a> From<&'a KvObj> for Record<'a> {
    fn from(obj: &'a KvObj) -> Self {
        Record {
            data_type: obj.header.data_type,
            encoding: obj.header.encoding,
            expire_at: obj.expire_at,
            key: &obj.key,
            value: match &obj.value {
                ValueRepr::Int(n) => Value::String(n.to_string().into_bytes().into()),
                ValueRepr::Inline(bytes) | ValueRepr::Raw(bytes) => {
                    Value::String((&**bytes).into())
                }
                ValueRepr::List(list) => Value::List(list),
                ValueRepr::Hash(hash) => Value::Hash(hash),
                ValueRepr::Set(set) => Value::Set(set),
                ValueRepr::ZSet(zset) => Value::ZSet(zset),
            },
        }
    }
}

impl<'a> From<&'a Entry> for Record<'a> {
    fn from(entry: &'a Entry) -> Self {
        Record {
            data_type: entry.data_type(),
            encoding: entry.encoding(),
            expire_at: entry.expire_at(),
            key: entry.key(),
            value: match entry.as_coll_val() {
                None => Value::String(entry.str_value_bytes().into()),
                Some(CollVal::List(list)) => Value::List(list),
                Some(CollVal::Hash(hash)) => Value::Hash(hash),
                Some(CollVal::Set(set)) => Value::Set(set),
                Some(CollVal::ZSet(zset)) => Value::ZSet(zset),
            },
        }
    }
}

impl Record<'_> {
    /// Write the record to `out`. If it is not `sorted`, the elements of a large hash or set come in the
    /// order of its table, which is another one in every process. Sorting them takes copies of all of them.
    fn write(&self, out: &mut impl Write, sorted: bool) -> io::Result<()> {
        self.write_head(out)?;
        match &self.value {
            Value::String(value) => put_bytes(out, value),
            Value::List(list) => {
                put_count(out, list.len())?;
                list.try_each(|element| put_bytes(out, element))
            }
            Value::Hash(hash) => {
                put_count(out, hash.len())?;
                let mut put = |field: &[u8], value: &[u8]| {
                    put_bytes(out, field)?;
                    put_bytes(out, value)
                };
                if sorted {
                    let mut pairs = hash.pairs();
                    pairs.sort_unstable();
                    pairs
                        .iter()
                        .try_for_each(|(field, value)| put(field, value))?;
                } else {
                    hash.try_each(put)?;
                }
                if hash.has_field_ttls() {
                    put_count(out, hash.count_deadlines())?;
                    // They always come in the same order.
                    hash.try_each_deadline(|field, UnixMillis(deadline)| {
                        put_bytes(out, field)?;
                        out.write_all(&deadline.to_le_bytes())
                    })?;
                }
                Ok(())
            }
            Value::Set(set) => {
                put_count(out, set.len())?;
                if sorted {
                    let mut members = set.members();
                    members.sort_unstable();
                    members.iter().try_for_each(|member| put_bytes(out, member))
                } else {
                    set.try_each(|member| put_bytes(out, member))
                }
            }
            // By score and member, so it is always in order.
            Value::ZSet(zset) => {
                put_count(out, zset.len())?;
                zset.try_each(|member, score| {
                    put_bytes(out, member)?;
                    out.write_all(&score.to_le_bytes())
                })
            }
        }
    }

    /// Write everything that comes before the value ([`RecordHead`]).
    fn write_head(&self, out: &mut impl Write) -> io::Result<()> {
        let enc_tag = match self.value {
            Value::Hash(hash) if hash.has_field_ttls() && self.encoding == Encoding::HashTable => {
                enc_tag::HASHTABLEEX
            }
            _ => enc_to_tag(self.encoding),
        };
        let has_deadline = u8::from(self.expire_at.is_some());
        out.write_all(&[type_to_tag(self.data_type), enc_tag, has_deadline])?;
        if let Some(UnixMillis(deadline)) = self.expire_at {
            out.write_all(&deadline.to_le_bytes())?;
        }
        put_bytes(out, self.key)
    }
}

/// Write a byte string: its length and its bytes.
pub(crate) fn put_bytes(out: &mut impl Write, bytes: &[u8]) -> io::Result<()> {
    put_count(out, bytes.len())?;
    out.write_all(bytes)
}

/// Write a length or a number of elements.
fn put_count(out: &mut impl Write, count: usize) -> io::Result<()> {
    let count = u32::try_from(count).map_err(|_| {
        let error = format!("a record has no room for {count} bytes or elements");
        io::Error::new(io::ErrorKind::InvalidData, error)
    })?;
    out.write_all(&count.to_le_bytes())
}

/// The record of `obj`, for [`decode_kvobj`]. Two objects that are the same have the same bytes.
///
/// If a string in it is longer than 4 GiB, or a collection has more than 4 billion elements, the record is
/// empty. No decoder takes that for one.
#[must_use]
pub fn encode_kvobj(obj: &KvObj) -> Vec<u8> {
    let mut out = Vec::with_capacity(32 + obj.key.len());
    let written = Record::from(obj).write(&mut out, true);
    written.map_or_else(|_| Vec::new(), |()| out)
}

/// Write the record of `entry` to `out`, piece by piece and without a copy of anything. It says the same as
/// that of [`encode_kvobj`], but the elements of a large hash or set come in no particular order.
///
/// # Errors
///
/// Those of `out`, and if a string in it is longer than 4 GiB, or a collection has more than 4 billion
/// elements.
pub fn write_entry(out: &mut impl Write, entry: &Entry) -> io::Result<()> {
    Record::from(entry).write(out, false)
}

/// Write only the beginning of the record of `entry`, for [`RecordHead::read`].
pub(crate) fn write_head(out: &mut impl Write, entry: &Entry) -> io::Result<()> {
    Record::from(entry).write_head(out)
}

/// How many bytes [`write_entry`] writes for `entry`.
///
/// # Errors
///
/// The same as those of [`write_entry`].
pub fn record_len(entry: &Entry) -> io::Result<u64> {
    struct Counter(u64);
    impl Write for Counter {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0 += bytes.len() as u64;
            Ok(bytes.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let mut counter = Counter(0);
    write_entry(&mut counter, entry)?;
    Ok(counter.0)
}

// ---------------------------------------------------------------------------
// Decode.
// ---------------------------------------------------------------------------

/// Where a record comes from: a byte string, or a file that is read piece by piece.
pub trait RecordSource {
    /// The next `count` bytes, or `None` if there are not that many.
    fn take_bytes(&mut self, count: usize) -> Option<&[u8]>;

    /// Go past the next `count` bytes, or say `None` if there are not that many.
    fn skip_bytes(&mut self, count: u64) -> Option<()>;

    /// Whether the record ends here.
    fn is_at_end(&self) -> bool;

    /// The next byte.
    fn take_u8(&mut self) -> Option<u8> {
        self.take_bytes(1).map(|bytes| bytes[0])
    }

    /// The next 4 bytes as a number.
    fn take_u32(&mut self) -> Option<u32> {
        let bytes = self.take_bytes(4)?;
        Some(u32::from_le_bytes(bytes.try_into().ok()?))
    }

    /// The next 8 bytes as a number.
    fn take_u64(&mut self) -> Option<u64> {
        let bytes = self.take_bytes(8)?;
        Some(u64::from_le_bytes(bytes.try_into().ok()?))
    }

    /// The next byte string, which begins with its length.
    fn take_string(&mut self) -> Option<&[u8]> {
        let len = self.take_u32()?;
        self.take_bytes(len as usize)
    }

    /// Go past the next byte string.
    fn skip_string(&mut self) -> Option<()> {
        let len = self.take_u32()?;
        self.skip_bytes(len.into())
    }
}

impl RecordSource for &[u8] {
    fn take_bytes(&mut self, count: usize) -> Option<&[u8]> {
        let (taken, rest) = self.split_at_checked(count)?;
        *self = rest;
        Some(taken)
    }

    fn skip_bytes(&mut self, count: u64) -> Option<()> {
        self.take_bytes(usize::try_from(count).ok()?).map(|_| ())
    }

    fn is_at_end(&self) -> bool {
        self.is_empty()
    }
}

/// The beginning of a record: everything but the value. That is the rest of it, and it can be read
/// ([`Self::read_value`]), or only be checked ([`Self::check_value`]), or be skipped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordHead {
    /// The key.
    pub key: Box<[u8]>,
    /// When it expires.
    pub expire_at: Option<UnixMillis>,
    type_tag: u8,
    encoding: Encoding,
    has_field_deadlines: bool,
}

impl RecordHead {
    /// Read the beginning of a record. `None` if it is cut off, or if this version does not know such a
    /// record.
    pub fn read(source: &mut impl RecordSource) -> Option<Self> {
        let type_tag = source.take_u8()?;
        let enc_tag = source.take_u8()?;
        let encoding = tag_to_enc(enc_tag)?;
        let expire_at = match source.take_u8()? {
            0 => None,
            1 => Some(UnixMillis(source.take_u64()?)),
            _ => return None,
        };
        Some(RecordHead {
            key: source.take_string()?.into(),
            expire_at,
            type_tag,
            encoding,
            has_field_deadlines: matches!(enc_tag, enc_tag::LISTPACKEX | enc_tag::HASHTABLEEX),
        })
    }

    /// What kind of value it is. `None`: this version does not know it.
    pub(crate) fn data_type(&self) -> Option<DataType> {
        Some(match self.type_tag {
            type_tag::STRING => DataType::String,
            type_tag::LIST => DataType::List,
            type_tag::SET => DataType::Set,
            type_tag::HASH => DataType::Hash,
            type_tag::ZSET => DataType::ZSet,
            _ => return None,
        })
    }

    /// The form in which the value is kept.
    pub(crate) fn encoding(&self) -> Encoding {
        self.encoding
    }

    /// Read the value, and put the object together. It gets the form that is in the record, whatever this
    /// server would choose for it. `None` if the value is cut off or followed by something else, or if this
    /// version does not know its type.
    pub fn read_value(&self, source: &mut impl RecordSource) -> Option<KvObj> {
        let limits = &EncodingThresholds::unlimited();
        let (key, expire_at) = (&*self.key, self.expire_at);
        // The field or member whose value or score comes next.
        let mut name = Vec::new();
        let obj = match self.type_tag {
            type_tag::STRING => {
                let mut obj = KvObj::from_bytes(key, source.take_string()?, expire_at);
                obj.header.encoding = self.encoding;
                obj
            }
            type_tag::LIST => {
                let mut list = ListVal::new();
                for _ in 0..source.take_u32()? {
                    list.push_back(source.take_string()?, limits);
                }
                if self.encoding == Encoding::QuickList {
                    list.force_quicklist();
                }
                KvObj::from_list(key, list, expire_at)
            }
            type_tag::HASH => {
                let mut hash = HashVal::new();
                if self.encoding == Encoding::HashTable {
                    hash.force_large_encoding();
                }
                for _ in 0..source.take_u32()? {
                    copy_to(&mut name, source.take_string()?);
                    hash.set(&name, source.take_string()?, limits);
                }
                if self.has_field_deadlines {
                    for _ in 0..source.take_u32()? {
                        copy_to(&mut name, source.take_string()?);
                        hash.set_field_ttl(&name, UnixMillis(source.take_u64()?));
                    }
                }
                KvObj::from_hash(key, hash, expire_at)
            }
            type_tag::SET => {
                let mut set = SetVal::new();
                match self.encoding {
                    Encoding::HashTable => set.force_large_encoding(),
                    Encoding::ListPack => set.force_listpack(),
                    _ => {}
                }
                for _ in 0..source.take_u32()? {
                    set.add(source.take_string()?, limits);
                }
                KvObj::from_set(key, set, expire_at)
            }
            type_tag::ZSET => {
                let mut zset = ZSetVal::new();
                if self.encoding == Encoding::SkipList {
                    zset.force_large_encoding();
                }
                for _ in 0..source.take_u32()? {
                    copy_to(&mut name, source.take_string()?);
                    zset.put(&name, take_score(source)?, limits);
                }
                KvObj::from_zset(key, zset, expire_at)
            }
            _ => return None,
        };
        source.is_at_end().then_some(obj)
    }

    /// Whether [`Self::read_value`] can read the value. This only goes through it, and does not put anything
    /// together.
    pub fn check_value(&self, source: &mut impl RecordSource) -> bool {
        self.skip_value(source).is_some() && source.is_at_end()
    }

    fn skip_value(&self, source: &mut impl RecordSource) -> Option<()> {
        // Skip elements that have so many strings each, and then a deadline or not.
        let mut elements = |strings: usize, deadline: bool| {
            for _ in 0..source.take_u32()? {
                for _ in 0..strings {
                    source.skip_string()?;
                }
                if deadline {
                    source.skip_bytes(8)?;
                }
            }
            Some(())
        };
        match self.type_tag {
            type_tag::STRING => source.skip_string(),
            type_tag::LIST | type_tag::SET => elements(1, false),
            type_tag::HASH => {
                elements(2, false)?;
                if self.has_field_deadlines {
                    elements(1, true)?;
                }
                Some(())
            }
            type_tag::ZSET => {
                for _ in 0..source.take_u32()? {
                    source.skip_string()?;
                    take_score(source)?;
                }
                Some(())
            }
            _ => None,
        }
    }
}

/// The next score. No command gives a member one that is not a number, and the order of a sorted set has
/// no place for it.
pub(crate) fn take_score(source: &mut impl RecordSource) -> Option<f64> {
    Some(f64::from_bits(source.take_u64()?)).filter(|score| !score.is_nan())
}

fn copy_to(copy: &mut Vec<u8>, bytes: &[u8]) {
    copy.clear();
    copy.extend_from_slice(bytes);
}

/// The object of a `record`. `None` if this version does not know such a record, or if it is cut off or
/// followed by something else.
#[must_use]
pub fn decode_kvobj(mut record: &[u8]) -> Option<KvObj> {
    RecordHead::read(&mut record)?.read_value(&mut record)
}

#[cfg(test)]
mod tests {
    use super::*;
    use ironcache_storage::{LATEST_FIELD_DEADLINE, NewValueOwned};
    use ironcache_store::ShardStore;

    /// So many different names.
    fn names(count: usize) -> Vec<Vec<u8>> {
        (0..count)
            .map(|i| format!("name-{i:06}").into_bytes())
            .collect()
    }

    fn object(key: &str, value: NewValueOwned) -> KvObj {
        let limits = &EncodingThresholds::defaults();
        KvObj::from_new_owned(key.as_bytes(), value, None, limits)
    }

    fn list(elements: Vec<Vec<u8>>) -> KvObj {
        object("list", NewValueOwned::list(elements))
    }

    fn hash_of(fields: Vec<Vec<u8>>) -> KvObj {
        let pair = |name: Vec<u8>| (name.clone(), name);
        object(
            "hash",
            NewValueOwned::hash(fields.into_iter().map(pair).collect()),
        )
    }

    fn hash(count: usize) -> KvObj {
        hash_of(names(count))
    }

    fn set(members: Vec<Vec<u8>>) -> KvObj {
        object("set", NewValueOwned::set(members))
    }

    fn zset(count: usize) -> KvObj {
        // The first ones share their score.
        let scores = (0..count).map(|i| if i < 2 { -1.5 } else { i as f64 });
        object(
            "zset",
            NewValueOwned::zset(names(count).into_iter().zip(scores).collect()),
        )
    }

    /// An object of every type in every form, and the form that it has.
    fn samples() -> Vec<(KvObj, Encoding)> {
        let string = |value: &[u8]| KvObj::from_bytes(b"string", value, None);
        let expiring = |value: &[u8], deadline| {
            KvObj::from_bytes(b"\0\xFF", value, Some(UnixMillis(deadline)))
        };
        let with_deadlines = |mut obj: KvObj| {
            let hash = obj.as_hash_mut().unwrap();
            hash.set_field_ttl(b"name-000001", UnixMillis(999));
            hash.set_field_ttl(b"name-000000", LATEST_FIELD_DEADLINE);
            obj.recompute_encoding();
            obj
        };
        let mut samples = vec![
            (string(b"12345"), Encoding::Int),
            (string(b"0"), Encoding::Int),
            (string(i64::MIN.to_string().as_bytes()), Encoding::Int),
            (string(i64::MAX.to_string().as_bytes()), Encoding::Int),
            (string(b"a few words"), Encoding::EmbStr),
            (string(b"\0\x01\xFE"), Encoding::EmbStr),
            (string(b""), Encoding::EmbStr),
            (string(&[b'x'; 1024]), Encoding::Raw),
            (expiring(b"-9", 1), Encoding::Int),
            (expiring(b"value", u64::MAX), Encoding::EmbStr),
            (list(names(3)), Encoding::ListPack),
            (list(vec![vec![b'z'; 16 * 1024]; 2]), Encoding::QuickList),
            (hash(2), Encoding::ListPack),
            (hash(600), Encoding::HashTable),
            (with_deadlines(hash(2)), Encoding::ListPackEx),
            (with_deadlines(hash(600)), Encoding::HashTable),
            (
                set(vec![b"3".to_vec(), b"-1".to_vec(), b"2".to_vec()]),
                Encoding::IntSet,
            ),
            (set(names(2)), Encoding::ListPack),
            (set(names(200)), Encoding::HashTable),
            (zset(3), Encoding::ListPack),
            (zset(200), Encoding::SkipList),
        ];
        // They keep their form when they shrink, a list as long as it takes more than half of what a listpack may.
        let mut small = list(vec![vec![b'z'; 16 * 1024]; 2]);
        let thresholds = EncodingThresholds::defaults();
        small.as_list_mut().unwrap().trim(0, 0, &thresholds);
        samples.push((small, Encoding::QuickList));
        let mut small = hash(600);
        for name in &names(600)[2..] {
            small.as_hash_mut().unwrap().del(name);
        }
        samples.push((small, Encoding::HashTable));
        let mut small = set(names(200));
        for name in &names(200)[2..] {
            small.as_set_mut().unwrap().remove(name);
        }
        samples.push((small, Encoding::HashTable));
        let mut only_numbers = set(vec![b"1".to_vec(), b"x".to_vec(), b"2".to_vec()]);
        only_numbers.as_set_mut().unwrap().remove(b"x");
        samples.push((only_numbers, Encoding::ListPack));
        let mut small = zset(200);
        for name in &names(200)[2..] {
            small.as_zset_mut().unwrap().remove(name);
        }
        samples.push((small, Encoding::SkipList));
        for (obj, encoding) in &samples {
            assert_eq!(obj.header.encoding, *encoding, "{obj:?}");
        }
        samples
    }

    /// Check that `decoded` is the same as `obj`.
    fn assert_same(decoded: KvObj, obj: &KvObj) {
        assert_eq!(decoded.header.data_type, obj.header.data_type, "{obj:?}");
        assert_eq!(decoded.header.encoding, obj.header.encoding, "{obj:?}");
        assert_eq!(decoded.expire_at, obj.expire_at, "{obj:?}");
        // This has everything that is in the value.
        assert!(encode_kvobj(&decoded) == encode_kvobj(obj), "{obj:?}");
        // What a value costs is not in the bytes. The decoder works it out as it builds the value.
        let mut store = ShardStore::new(1);
        store.insert_object(0, decoded);
        assert_eq!(
            ironcache_storage::Store::used_memory(&store),
            store.recounted_memory(),
            "{obj:?}"
        );
    }

    #[test]
    fn every_object_comes_back_as_it_was() {
        for (obj, _) in samples() {
            assert_same(decode_kvobj(&encode_kvobj(&obj)).unwrap(), &obj);
            let entry = Entry::from_kvobj(obj.clone());
            let mut record = Vec::new();
            write_entry(&mut record, &entry).unwrap();
            assert_eq!(record_len(&entry).unwrap(), record.len() as u64, "{obj:?}");
            assert_same(decode_kvobj(&record).unwrap(), &obj);
        }
    }

    /// Two stores with the same data have to be able to find that out.
    #[test]
    fn the_same_object_always_has_the_same_record() {
        // Small ones, which are in the order in which they were filled, and large ones.
        for count in [20, 600] {
            for object_of in [set, hash_of] {
                let mut members = names(count);
                let one = encode_kvobj(&object_of(members.clone()));
                members.reverse();
                assert!(encode_kvobj(&object_of(members)) == one);
            }
        }
    }

    /// For every element, a small form looks at all that it has already. If a large collection was put
    /// together in such a form, this would take so many minutes that the test would be stopped.
    #[test]
    fn a_large_collection_is_put_together_quickly() {
        for obj in [hash(200_000), set(names(200_000)), zset(200_000)] {
            let decoded = decode_kvobj(&encode_kvobj(&obj)).unwrap();
            assert_eq!(decoded.collection_len(), Some(200_000));
            assert_eq!(decoded.header.encoding, obj.header.encoding);
        }
    }

    /// Whether the check says that `record` can be read.
    fn is_readable(mut record: &[u8]) -> bool {
        RecordHead::read(&mut record).is_some_and(|head| head.check_value(&mut record))
    }

    #[test]
    fn the_check_and_the_decoder_agree() {
        let mut unreadable = 0;
        for (obj, _) in samples() {
            let record = encode_kvobj(&obj);
            assert!(is_readable(&record), "{obj:?}");
            // The beginning and the end are the interesting parts of the long ones.
            let places = (0..record.len()).filter(|i| *i < 200 || record.len() - i < 100);
            for at in places {
                assert!(!is_readable(&record[..at]), "{obj:?} until {at}");
                assert!(decode_kvobj(&record[..at]).is_none(), "{obj:?} until {at}");
                for change in [1, 0x80, 0xFF] {
                    let mut changed = record.clone();
                    changed[at] ^= change;
                    let decoded = decode_kvobj(&changed).is_some();
                    assert_eq!(is_readable(&changed), decoded, "{obj:?} at {at}: {change}");
                    unreadable += u32::from(!decoded);
                }
            }
            let too_long = [&record[..], b"\0"].concat();
            assert!(!is_readable(&too_long) && decode_kvobj(&too_long).is_none());
        }
        assert!(unreadable > 1_000, "{unreadable}");
    }

    #[test]
    fn a_score_that_is_no_number_is_not_read() {
        for count in [3, 200] {
            let record = encode_kvobj(&zset(count));
            // The score of the last member is at the end.
            let (rest, _) = record.split_at(record.len() - 8);
            for (score, is_right) in [(f64::INFINITY, true), (f64::NAN, false), (-f64::NAN, false)]
            {
                let changed = [rest, &score.to_le_bytes()].concat();
                assert_eq!(is_readable(&changed), is_right, "{score}");
                assert_eq!(decode_kvobj(&changed).is_some(), is_right, "{score}");
            }
        }
    }

    /// Otherwise the hash would count more fields whose time is up than it has.
    #[test]
    fn a_deadline_for_a_field_that_is_not_there_is_left_out() {
        let mut obj = hash(2);
        let fields = obj.as_hash_mut().unwrap();
        fields.set_field_ttl(b"name-000001", UnixMillis(999));
        obj.recompute_encoding();
        let mut record = encode_kvobj(&obj);
        // At the end is the name of the field, and then its deadline.
        let last_of_name = record.len() - 8 - 1;
        assert_eq!(record[last_of_name], b'1');
        record[last_of_name] = b'2';
        assert!(is_readable(&record));
        let mut decoded = decode_kvobj(&record).unwrap();
        let fields = decoded.as_hash_mut().unwrap();
        assert_eq!(
            (fields.len(), fields.count_expired(UnixMillis(999))),
            (2, 0)
        );
    }

    #[test]
    fn what_is_unknown_is_not_read() {
        // Without a deadline, and with an empty key and an empty value.
        let record = |type_tag, enc_tag, flag| {
            let mut record = vec![type_tag, enc_tag, flag];
            record.extend_from_slice(&[0; 8]);
            record
        };
        assert!(decode_kvobj(&record(type_tag::STRING, enc_tag::RAW, 0)).is_some());
        for (type_tag, enc_tag, flag) in [
            (250, enc_tag::RAW, 0),
            (type_tag::STRING, 99, 0),
            (type_tag::STRING, enc_tag::RAW, 2),
        ] {
            assert!(decode_kvobj(&record(type_tag, enc_tag, flag)).is_none());
            assert!(!is_readable(&record(type_tag, enc_tag, flag)));
        }
    }

    #[test]
    fn a_length_that_does_not_fit_is_an_error() {
        let mut out = Vec::new();
        put_count(&mut out, u32::MAX as usize).unwrap();
        assert_eq!(out, [0xFF; 4]);
        let error = put_count(&mut out, u32::MAX as usize + 1).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert_eq!(out.len(), 4);
    }
}
