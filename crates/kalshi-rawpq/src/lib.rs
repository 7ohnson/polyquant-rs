use anyhow::{bail, Context, Result};
use arrow_array::builder::{BinaryBuilder, BooleanBuilder, FixedSizeBinaryBuilder, Int64Builder, StringBuilder};
use arrow_array::{Array, ArrayRef, BinaryArray, BooleanArray, FixedSizeBinaryArray, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, Encoding, ZstdLevel};
use parquet::file::properties::WriterProperties;
use parquet::file::metadata::KeyValue;
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;
use sha2::{Digest, Sha256};
use std::borrow::Cow;
use std::fmt::Write as _;
use std::io::{BufRead, Write};
use std::path::Path;
use std::sync::Arc;

const I64: [&str; 11] = [
    "recv_wall_ns", "recv_mono_ns", "raw_wall_ns", "sending_ts_ms", "sent_ts_ms", "sid", "seq", "fr_sending_ts_ms", "clock",
    "ts_ms", "tts",
];
const DELTA: [&str; 9] =
    ["recv_wall_ns", "recv_mono_ns", "sending_ts_ms", "sent_ts_ms", "seq", "fr_sending_ts_ms", "clock", "ts_ms", "tts"];
const STR: [&str; 17] = [
    "ts_prec", "channel", "ticker", "type", "mt", "market_id", "price", "delta", "side", "ts_str", "yes_p", "no_p", "count",
    "tk_side", "tk_out", "tk_book", "mm_json",
];
const BOOL: [&str; 2] = ["fr_noseq", "block"];
pub const COLS: [&str; 32] = [
    "recv_wall_ns", "recv_mono_ns", "raw_wall_ns", "sending_ts_ms", "ts_prec", "sent_ts_ms", "channel", "ticker", "type", "sid",
    "seq", "fr_sending_ts_ms", "fr_noseq", "mt", "market_id", "clock", "price", "delta", "side", "ts_str", "ts_ms", "trade_id",
    "yes_p", "no_p", "count", "tk_side", "tk_out", "tk_book", "block", "tts", "mm_json", "raw",
];
const ROW_GROUP: usize = 1 << 20;
const BATCH: usize = 1 << 16;
pub const META_FINAL_NL: &str = "rawpq.final_newline";
pub const META_LINES: &str = "rawpq.lines";

pub fn schema() -> SchemaRef {
    Arc::new(Schema::new(
        COLS.iter()
            .map(|&c| {
                let t = if I64.contains(&c) {
                    DataType::Int64
                } else if STR.contains(&c) {
                    DataType::Utf8
                } else if BOOL.contains(&c) {
                    DataType::Boolean
                } else if c == "trade_id" {
                    DataType::FixedSizeBinary(16)
                } else {
                    DataType::Binary
                };
                Field::new(c, t, true)
            })
            .collect::<Vec<_>>(),
    ))
}

fn present<'de, D: Deserializer<'de>, T: Deserialize<'de>>(d: D) -> Result<Option<Option<T>>, D::Error> {
    Ok(Some(Option::deserialize(d)?))
}

#[derive(Deserialize)]
struct Top<'a> {
    recv_wall_ns: Option<i64>,
    recv_mono_ns: Option<i64>,
    raw_wall_ns: Option<i64>,
    sending_ts_ms: Option<i64>,
    #[serde(borrow)]
    ts_prec: Option<Cow<'a, str>>,
    sent_ts_ms: Option<i64>,
    #[serde(borrow)]
    channel: Option<Cow<'a, str>>,
    #[serde(borrow)]
    ticker: Option<Cow<'a, str>>,
    #[serde(borrow)]
    msg: &'a RawValue,
}

#[derive(Deserialize)]
struct Fr<'a> {
    #[serde(borrow, rename = "type")]
    typ: Option<Cow<'a, str>>,
    sid: Option<i64>,
    #[serde(default, deserialize_with = "present")]
    seq: Option<Option<i64>>,
    #[serde(borrow)]
    msg: &'a RawValue,
    sending_ts_ms: Option<i64>,
}

#[derive(Deserialize)]
struct Md<'a> {
    #[serde(borrow)]
    market_ticker: Option<Cow<'a, str>>,
    #[serde(borrow)]
    market_id: Option<Cow<'a, str>>,
    clock: Option<i64>,
    #[serde(borrow)]
    price_dollars: Option<Cow<'a, str>>,
    #[serde(borrow)]
    delta_fp: Option<Cow<'a, str>>,
    #[serde(borrow)]
    side: Option<Cow<'a, str>>,
    #[serde(borrow)]
    ts: Option<Cow<'a, str>>,
    ts_ms: Option<i64>,
}

#[derive(Deserialize)]
struct Mt<'a> {
    #[serde(borrow)]
    trade_id: Cow<'a, str>,
    #[serde(borrow)]
    market_ticker: Option<Cow<'a, str>>,
    #[serde(borrow)]
    yes_price_dollars: Option<Cow<'a, str>>,
    #[serde(borrow)]
    no_price_dollars: Option<Cow<'a, str>>,
    #[serde(borrow)]
    count_fp: Option<Cow<'a, str>>,
    #[serde(borrow)]
    taker_side: Option<Cow<'a, str>>,
    #[serde(borrow)]
    taker_outcome_side: Option<Cow<'a, str>>,
    #[serde(borrow)]
    taker_book_side: Option<Cow<'a, str>>,
    is_block_trade: Option<bool>,
    ts: Option<i64>,
    ts_ms: Option<i64>,
}

#[derive(Default, Clone)]
pub struct Row<'a> {
    pub recv_wall_ns: Option<i64>,
    pub recv_mono_ns: Option<i64>,
    pub raw_wall_ns: Option<i64>,
    pub sending_ts_ms: Option<i64>,
    pub ts_prec: Option<Cow<'a, str>>,
    pub sent_ts_ms: Option<i64>,
    pub channel: Option<Cow<'a, str>>,
    pub ticker: Option<Cow<'a, str>>,
    pub typ: Option<Cow<'a, str>>,
    pub sid: Option<i64>,
    pub seq: Option<i64>,
    pub fr_sending_ts_ms: Option<i64>,
    pub fr_noseq: Option<bool>,
    pub mt: Option<Cow<'a, str>>,
    pub market_id: Option<Cow<'a, str>>,
    pub clock: Option<i64>,
    pub price: Option<Cow<'a, str>>,
    pub delta: Option<Cow<'a, str>>,
    pub side: Option<Cow<'a, str>>,
    pub ts_str: Option<Cow<'a, str>>,
    pub ts_ms: Option<i64>,
    pub trade_id: Option<[u8; 16]>,
    pub yes_p: Option<Cow<'a, str>>,
    pub no_p: Option<Cow<'a, str>>,
    pub count: Option<Cow<'a, str>>,
    pub tk_side: Option<Cow<'a, str>>,
    pub tk_out: Option<Cow<'a, str>>,
    pub tk_book: Option<Cow<'a, str>>,
    pub block: Option<bool>,
    pub tts: Option<i64>,
    pub mm_json: Option<Cow<'a, str>>,
    pub raw: Option<&'a [u8]>,
}

enum Kind {
    Delta,
    Trade,
    Json,
}
impl Row<'_> {
    fn kind(&self) -> Kind {
        if self.mm_json.is_some() {
            Kind::Json
        } else if self.trade_id.is_some() {
            Kind::Trade
        } else {
            Kind::Delta
        }
    }
}

pub fn encode(body: &[u8]) -> Row<'_> {
    let raw = Row { raw: Some(body), ..Row::default() };
    let Ok(s) = std::str::from_utf8(body) else { return raw };
    let Some(mut r) = encode_json(s) else { return raw };
    let mut buf = String::with_capacity(body.len());
    write_line(&mut buf, &r);
    if buf.as_bytes() == body {
        return r;
    }
    if r.mm_json.is_none() {
        let Some(j) = inner_json(s) else { return raw };
        r = Row { mm_json: Some(Cow::Borrowed(j)), ..strip_mm(r) };
        buf.clear();
        write_line(&mut buf, &r);
        if buf.as_bytes() == body {
            return r;
        }
    }
    raw
}

fn inner_json(s: &str) -> Option<&str> {
    let t: Top = serde_json::from_str(s).ok()?;
    let f: Fr = serde_json::from_str(t.msg.get()).ok()?;
    Some(f.msg.get())
}

fn strip_mm(r: Row<'_>) -> Row<'_> {
    Row {
        recv_wall_ns: r.recv_wall_ns,
        recv_mono_ns: r.recv_mono_ns,
        raw_wall_ns: r.raw_wall_ns,
        sending_ts_ms: r.sending_ts_ms,
        ts_prec: r.ts_prec,
        sent_ts_ms: r.sent_ts_ms,
        channel: r.channel,
        ticker: r.ticker,
        typ: r.typ,
        sid: r.sid,
        seq: r.seq,
        fr_sending_ts_ms: r.fr_sending_ts_ms,
        fr_noseq: r.fr_noseq,
        ..Row::default()
    }
}

fn encode_json(s: &str) -> Option<Row<'_>> {
    let t: Top = serde_json::from_str(s).ok()?;
    let f: Fr = serde_json::from_str(t.msg.get()).ok()?;
    let mut r = Row {
        recv_wall_ns: t.recv_wall_ns,
        recv_mono_ns: t.recv_mono_ns,
        raw_wall_ns: t.raw_wall_ns,
        sending_ts_ms: t.sending_ts_ms,
        ts_prec: t.ts_prec,
        sent_ts_ms: t.sent_ts_ms,
        channel: t.channel,
        ticker: t.ticker,
        sid: f.sid,
        seq: f.seq.flatten(),
        fr_noseq: Some(f.seq.is_none()),
        fr_sending_ts_ms: f.sending_ts_ms,
        ..Row::default()
    };
    let mm = f.msg.get();
    let same_tk = |m: &Option<Cow<'_, str>>| m.is_some() && m.as_deref() == r.ticker.as_deref();
    match f.typ.as_deref() {
        Some("orderbook_delta") => match serde_json::from_str::<Md>(mm) {
            Ok(m) => {
                r.mt = if same_tk(&m.market_ticker) { None } else { m.market_ticker };
                r.market_id = m.market_id;
                r.clock = m.clock;
                r.price = m.price_dollars;
                r.delta = m.delta_fp;
                r.side = m.side;
                r.ts_ms = m.ts_ms;
                r.ts_str = match (m.ts_ms, &m.ts) {
                    (Some(ms), Some(ts)) if iso_ms(ms) == *ts => None,
                    _ => m.ts,
                };
                if r.ts_str.is_none() && r.ts_ms.is_none() {
                    r.mm_json = Some(Cow::Borrowed(mm));
                }
            }
            Err(_) => r.mm_json = Some(Cow::Borrowed(mm)),
        },
        Some("trade") => match serde_json::from_str::<Mt>(mm).ok().and_then(|m| parse_uuid(&m.trade_id).map(|u| (m, u))) {
            Some((m, u)) => {
                r.trade_id = Some(u);
                r.mt = if same_tk(&m.market_ticker) { None } else { m.market_ticker };
                r.yes_p = m.yes_price_dollars;
                r.no_p = m.no_price_dollars;
                r.count = m.count_fp;
                r.tk_side = m.taker_side;
                r.tk_out = m.taker_outcome_side;
                r.tk_book = m.taker_book_side;
                r.block = m.is_block_trade;
                r.tts = m.ts;
                r.ts_ms = m.ts_ms;
            }
            None => r.mm_json = Some(Cow::Borrowed(mm)),
        },
        _ => r.mm_json = Some(Cow::Borrowed(mm)),
    }
    r.typ = f.typ;
    Some(r)
}

fn parse_uuid(s: &str) -> Option<[u8; 16]> {
    let b = s.as_bytes();
    if b.len() != 36 || [8, 13, 18, 23].iter().any(|&i| b[i] != b'-') {
        return None;
    }
    let hex: Vec<u8> = b.iter().copied().filter(|&c| c != b'-').collect();
    let mut out = [0u8; 16];
    for i in 0..16 {
        let h = |c: u8| match c {
            b'0'..=b'9' => Some(c - b'0'),
            b'a'..=b'f' => Some(c - b'a' + 10),
            _ => None,
        };
        out[i] = h(hex[2 * i])? << 4 | h(hex[2 * i + 1])?;
    }
    Some(out)
}

fn write_uuid(out: &mut String, u: &[u8; 16]) {
    for (i, x) in u.iter().enumerate() {
        if matches!(i, 4 | 6 | 8 | 10) {
            out.push('-');
        }
        let _ = write!(out, "{x:02x}");
    }
}

pub fn iso_ms(ms: i64) -> String {
    let (secs, r) = (ms.div_euclid(1000), ms.rem_euclid(1000));
    let (days, sod) = (secs.div_euclid(86400), secs.rem_euclid(86400));
    // civil_from_days(Howard Hinnant)
    let z = days + 719468;
    let era = z.div_euclid(146097);
    let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    let mut s = format!("{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}", sod / 3600, sod / 60 % 60, sod % 60);
    if r != 0 {
        let f = format!(".{r:03}");
        s.push_str(f.trim_end_matches('0'));
    }
    s.push('Z');
    s
}

fn w_i(out: &mut String, v: Option<i64>) {
    match v {
        Some(x) => {
            let _ = write!(out, "{x}");
        }
        None => out.push_str("null"),
    }
}
fn w_s(out: &mut String, v: Option<&str>) {
    match v {
        Some(x) => {
            let _ = serde_json::to_writer(unsafe { out.as_mut_vec() }, x);
        }
        None => out.push_str("null"),
    }
}
fn w_b(out: &mut String, v: Option<bool>) {
    out.push_str(match v {
        Some(true) => "true",
        Some(false) => "false",
        None => "null",
    });
}

pub fn write_line(out: &mut String, r: &Row<'_>) {
    let tk = r.ticker.as_deref();
    out.push_str("{\"recv_wall_ns\":");
    w_i(out, r.recv_wall_ns);
    out.push_str(",\"recv_mono_ns\":");
    w_i(out, r.recv_mono_ns);
    if r.raw_wall_ns.is_some() {
        out.push_str(",\"raw_wall_ns\":");
        w_i(out, r.raw_wall_ns);
    }
    out.push_str(",\"sending_ts_ms\":");
    w_i(out, r.sending_ts_ms);
    out.push_str(",\"ts_prec\":");
    w_s(out, r.ts_prec.as_deref());
    out.push_str(",\"sent_ts_ms\":");
    w_i(out, r.sent_ts_ms);
    out.push_str(",\"channel\":");
    w_s(out, r.channel.as_deref());
    out.push_str(",\"ticker\":");
    w_s(out, tk);
    out.push_str(",\"msg\":{\"type\":");
    w_s(out, r.typ.as_deref());
    out.push_str(",\"sid\":");
    w_i(out, r.sid);
    if r.fr_noseq != Some(true) {
        out.push_str(",\"seq\":");
        w_i(out, r.seq);
    }
    out.push_str(",\"msg\":");
    let mt = r.mt.as_deref().or(tk);
    match r.kind() {
        Kind::Json => out.push_str(r.mm_json.as_deref().unwrap_or("null")),
        Kind::Delta => {
            out.push_str("{\"market_ticker\":");
            w_s(out, mt);
            out.push_str(",\"market_id\":");
            w_s(out, r.market_id.as_deref());
            out.push_str(",\"clock\":");
            w_i(out, r.clock);
            out.push_str(",\"price_dollars\":");
            w_s(out, r.price.as_deref());
            out.push_str(",\"delta_fp\":");
            w_s(out, r.delta.as_deref());
            out.push_str(",\"side\":");
            w_s(out, r.side.as_deref());
            out.push_str(",\"ts\":");
            match (&r.ts_str, r.ts_ms) {
                (Some(t), _) => w_s(out, Some(t)),
                (None, Some(ms)) => w_s(out, Some(&iso_ms(ms))),
                (None, None) => out.push_str("null"),
            }
            out.push_str(",\"ts_ms\":");
            w_i(out, r.ts_ms);
            out.push('}');
        }
        Kind::Trade => {
            out.push_str("{\"trade_id\":\"");
            write_uuid(out, r.trade_id.as_ref().unwrap());
            out.push_str("\",\"market_ticker\":");
            w_s(out, mt);
            out.push_str(",\"yes_price_dollars\":");
            w_s(out, r.yes_p.as_deref());
            out.push_str(",\"no_price_dollars\":");
            w_s(out, r.no_p.as_deref());
            out.push_str(",\"count_fp\":");
            w_s(out, r.count.as_deref());
            out.push_str(",\"taker_side\":");
            w_s(out, r.tk_side.as_deref());
            out.push_str(",\"taker_outcome_side\":");
            w_s(out, r.tk_out.as_deref());
            out.push_str(",\"taker_book_side\":");
            w_s(out, r.tk_book.as_deref());
            out.push_str(",\"is_block_trade\":");
            w_b(out, r.block);
            out.push_str(",\"ts\":");
            w_i(out, r.tts);
            out.push_str(",\"ts_ms\":");
            w_i(out, r.ts_ms);
            out.push('}');
        }
    }
    out.push_str(",\"sending_ts_ms\":");
    w_i(out, r.fr_sending_ts_ms);
    out.push_str("}}");
}

struct Builders {
    i: Vec<(&'static str, Int64Builder)>,
    s: Vec<(&'static str, StringBuilder)>,
    b: Vec<(&'static str, BooleanBuilder)>,
    tid: FixedSizeBinaryBuilder,
    raw: BinaryBuilder,
    n: usize,
}

impl Builders {
    fn new() -> Self {
        Builders {
            i: I64.iter().map(|&c| (c, Int64Builder::new())).collect(),
            s: STR.iter().map(|&c| (c, StringBuilder::new())).collect(),
            b: BOOL.iter().map(|&c| (c, BooleanBuilder::new())).collect(),
            tid: FixedSizeBinaryBuilder::new(16),
            raw: BinaryBuilder::new(),
            n: 0,
        }
    }
    fn push(&mut self, r: &Row<'_>) {
        let iv = [
            r.recv_wall_ns, r.recv_mono_ns, r.raw_wall_ns, r.sending_ts_ms, r.sent_ts_ms, r.sid, r.seq, r.fr_sending_ts_ms,
            r.clock, r.ts_ms, r.tts,
        ];
        for ((_, b), v) in self.i.iter_mut().zip(iv) {
            b.append_option(v);
        }
        let sv = [
            &r.ts_prec, &r.channel, &r.ticker, &r.typ, &r.mt, &r.market_id, &r.price, &r.delta, &r.side, &r.ts_str, &r.yes_p,
            &r.no_p, &r.count, &r.tk_side, &r.tk_out, &r.tk_book, &r.mm_json,
        ];
        for ((_, b), v) in self.s.iter_mut().zip(sv) {
            b.append_option(v.as_deref());
        }
        for ((_, b), v) in self.b.iter_mut().zip([r.fr_noseq, r.block]) {
            b.append_option(v);
        }
        match &r.trade_id {
            Some(u) => self.tid.append_value(u).unwrap(),
            None => self.tid.append_null(),
        }
        self.raw.append_option(r.raw);
        self.n += 1;
    }
    fn finish(&mut self, sch: &SchemaRef) -> Result<RecordBatch> {
        let mut cols: Vec<(&str, ArrayRef)> = Vec::with_capacity(COLS.len());
        cols.extend(self.i.iter_mut().map(|(c, b)| (*c, Arc::new(b.finish()) as ArrayRef)));
        cols.extend(self.s.iter_mut().map(|(c, b)| (*c, Arc::new(b.finish()) as ArrayRef)));
        cols.extend(self.b.iter_mut().map(|(c, b)| (*c, Arc::new(b.finish()) as ArrayRef)));
        cols.push(("trade_id", Arc::new(self.tid.finish())));
        cols.push(("raw", Arc::new(self.raw.finish())));
        let ordered = COLS.iter().map(|c| cols.iter().find(|(n, _)| n == c).unwrap().1.clone()).collect();
        self.n = 0;
        Ok(RecordBatch::try_new(sch.clone(), ordered)?)
    }
}

pub fn writer_props(level: i32) -> Result<WriterProperties> {
    let mut p = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(level)?))
        .set_max_row_group_size(ROW_GROUP);
    for c in DELTA {
        p = p.set_column_dictionary_enabled(c.into(), false).set_column_encoding(c.into(), Encoding::DELTA_BINARY_PACKED);
    }
    Ok(p.build())
}

fn open_gz(p: &Path) -> Result<impl BufRead> {
    let f = std::fs::File::open(p).with_context(|| format!("打开 {}", p.display()))?;
    Ok(std::io::BufReader::with_capacity(1 << 20, flate2::read::MultiGzDecoder::new(std::io::BufReader::with_capacity(1 << 20, f))))
}

#[derive(Debug, Default, serde::Serialize)]
pub struct ConvStats {
    pub lines: u64,
    pub raw_lines: u64,
    pub mm_json_lines: u64,
    pub final_newline: bool,
    pub src_text_bytes: u64,
    pub src_sha256: String,
}

pub fn write_parquet(src: &Path, dst: &Path, level: i32) -> Result<ConvStats> {
    let mut rd = open_gz(src)?;
    let sch = schema();
    let mut w = ArrowWriter::try_new(std::fs::File::create(dst)?, sch.clone(), Some(writer_props(level)?))?;
    let mut st = ConvStats::default();
    let mut h = Sha256::new();
    let mut b = Builders::new();
    let mut line = Vec::with_capacity(1 << 16);
    loop {
        line.clear();
        let n = rd.read_until(b'\n', &mut line).with_context(|| format!("解压 {} 第 {} 行附近", src.display(), st.lines + 1))?;
        if n == 0 {
            break;
        }
        h.update(&line);
        st.src_text_bytes += n as u64;
        st.final_newline = line.last() == Some(&b'\n');
        let body = if st.final_newline { &line[..line.len() - 1] } else { &line[..] };
        let r = encode(body);
        st.raw_lines += u64::from(r.raw.is_some());
        st.mm_json_lines += u64::from(r.mm_json.is_some());
        b.push(&r);
        st.lines += 1;
        if b.n >= BATCH {
            w.write(&b.finish(&sch)?)?;
        }
    }
    if b.n > 0 {
        w.write(&b.finish(&sch)?)?;
    }
    for (k, v) in [(META_FINAL_NL, (st.final_newline as u8).to_string()), (META_LINES, st.lines.to_string())] {
        w.append_key_value_metadata(KeyValue::new(k.into(), v));
    }
    w.close()?;
    st.src_sha256 = hex(&h.finalize());
    Ok(st)
}

pub fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn col<'a, T: 'static>(b: &'a RecordBatch, name: &str) -> Result<&'a T> {
    b.column_by_name(name)
        .and_then(|c| c.as_any().downcast_ref::<T>())
        .with_context(|| format!("Parquet 缺列或类型不对:{name}"))
}

pub fn for_each_row(path: &Path, mut f: impl FnMut(&Row<'_>) -> Result<bool>) -> Result<(u64, bool)> {
    let file = std::fs::File::open(path).with_context(|| format!("打开 {}", path.display()))?;
    let bld = ParquetRecordBatchReaderBuilder::try_new(file)?.with_batch_size(BATCH);
    let kv = bld.metadata().file_metadata().key_value_metadata().cloned().unwrap_or_default();
    let meta = |k: &str| kv.iter().find(|x| x.key == k).and_then(|x| x.value.clone());
    let final_nl = meta(META_FINAL_NL).with_context(|| format!("{} 不是 rawpq 写的", path.display()))? == "1";
    let mut n = 0u64;
    for batch in bld.build()? {
        let b = batch?;
        let ii: Vec<&Int64Array> = I64.iter().map(|c| col(&b, c)).collect::<Result<_>>()?;
        let ss: Vec<&StringArray> = STR.iter().map(|c| col(&b, c)).collect::<Result<_>>()?;
        let bb: Vec<&BooleanArray> = BOOL.iter().map(|c| col(&b, c)).collect::<Result<_>>()?;
        let tid: &FixedSizeBinaryArray = col(&b, "trade_id")?;
        let raw: &BinaryArray = col(&b, "raw")?;
        let gi = |k: usize, j: usize| ii[k].is_valid(j).then(|| ii[k].value(j));
        let gs = |k: usize, j: usize| ss[k].is_valid(j).then(|| Cow::Borrowed(ss[k].value(j)));
        let gb = |k: usize, j: usize| bb[k].is_valid(j).then(|| bb[k].value(j));
        for j in 0..b.num_rows() {
            n += 1;
            let r = if raw.is_valid(j) {
                Row { raw: Some(raw.value(j)), ..Row::default() }
            } else {
                Row {
                        recv_wall_ns: gi(0, j),
                        recv_mono_ns: gi(1, j),
                        raw_wall_ns: gi(2, j),
                        sending_ts_ms: gi(3, j),
                        sent_ts_ms: gi(4, j),
                        sid: gi(5, j),
                        seq: gi(6, j),
                        fr_sending_ts_ms: gi(7, j),
                        clock: gi(8, j),
                        ts_ms: gi(9, j),
                        tts: gi(10, j),
                        ts_prec: gs(0, j),
                        channel: gs(1, j),
                        ticker: gs(2, j),
                        typ: gs(3, j),
                        mt: gs(4, j),
                        market_id: gs(5, j),
                        price: gs(6, j),
                        delta: gs(7, j),
                        side: gs(8, j),
                        ts_str: gs(9, j),
                        yes_p: gs(10, j),
                        no_p: gs(11, j),
                        count: gs(12, j),
                        tk_side: gs(13, j),
                        tk_out: gs(14, j),
                        tk_book: gs(15, j),
                        mm_json: gs(16, j),
                        fr_noseq: gb(0, j),
                        block: gb(1, j),
                        trade_id: tid.is_valid(j).then(|| tid.value(j).try_into().unwrap()),
                        raw: None,
                }
            };
            let ok = f(&r)?;
            if !ok {
                return Ok((n, final_nl));
            }
        }
    }
    Ok((n, final_nl))
}

pub fn text<'x>(r: &'x Row<'_>, buf: &'x mut String) -> &'x [u8] {
    match r.raw {
        Some(b) => b,
        None => {
            buf.clear();
            write_line(buf, r);
            buf.as_bytes()
        }
    }
}

pub fn for_each_body(path: &Path, mut f: impl FnMut(&[u8]) -> Result<bool>) -> Result<(u64, bool)> {
    let mut buf = String::with_capacity(1 << 12);
    for_each_row(path, |r| f(text(r, &mut buf)))
}

pub fn meta(path: &Path) -> Result<(u64, bool)> {
    let file = std::fs::File::open(path).with_context(|| format!("打开 {}", path.display()))?;
    let m = parquet::file::reader::SerializedFileReader::new(file)?;
    let fm = parquet::file::reader::FileReader::metadata(&m).file_metadata().clone();
    let kv = fm.key_value_metadata().cloned().unwrap_or_default();
    let nl = kv.iter().find(|x| x.key == META_FINAL_NL).and_then(|x| x.value.clone());
    Ok((fm.num_rows() as u64, nl.with_context(|| format!("{} 不是 rawpq 写的", path.display()))? == "1"))
}

pub fn for_each_line_row(path: &Path, mut f: impl FnMut(&Row<'_>) -> Result<bool>) -> Result<()> {
    let (rows, final_nl) = meta(path)?;
    let give = if final_nl { rows } else { rows.saturating_sub(1) };
    let mut i = 0u64;
    for_each_row(path, |r| {
        i += 1;
        if i > give || r.raw.is_some_and(|b| std::str::from_utf8(b).is_err()) {
            return Ok(false);
        }
        f(r)
    })?;
    Ok(())
}

pub fn line_of<'x>(r: &'x Row<'_>, buf: &'x mut String) -> &'x str {
    std::str::from_utf8(text(r, buf)).unwrap_or_default().trim_end()
}

pub fn for_each_line(path: &Path, mut f: impl FnMut(&str) -> Result<bool>) -> Result<()> {
    let mut buf = String::with_capacity(1 << 12);
    for_each_line_row(path, |r| f(line_of(r, &mut buf)))
}

pub fn cat(path: &Path, out: &mut impl Write) -> Result<u64> {
    let mut first = true;
    let (n, final_nl) = for_each_body(path, |b| {
        if !first {
            out.write_all(b"\n")?;
        }
        first = false;
        out.write_all(b)?;
        Ok(true)
    })?;
    if n > 0 && final_nl {
        out.write_all(b"\n")?;
    }
    Ok(n)
}

#[derive(Debug, serde::Serialize)]
pub struct Verify {
    pub lines: u64,
    pub src_sha256: String,
}

pub fn verify(src: &Path, pq: &Path) -> Result<Verify> {
    let mut rd = open_gz(src)?;
    let (mut hs, mut hr) = (Sha256::new(), Sha256::new());
    let mut line = Vec::with_capacity(1 << 16);
    let mut i = 0u64;
    let mut bad: Option<String> = None;
    let (n, final_nl) = for_each_body(pq, |b| {
        if i > 0 {
            hr.update(b"\n");
        }
        i += 1;
        hr.update(b);
        line.clear();
        let k = rd.read_until(b'\n', &mut line)?;
        hs.update(&line);
        if k == 0 || line.strip_suffix(b"\n").unwrap_or(&line) != b {
            bad = Some(format!("第 {i} 行{}", if k == 0 { "原文件已到头" } else { "内容不同" }));
            return Ok(false);
        }
        Ok(true)
    })?;
    if let Some(e) = bad {
        bail!("{} 还原与 {} 不一致:{e}", pq.display(), src.display());
    }
    if n > 0 && final_nl {
        hr.update(b"\n");
    }
    line.clear();
    if rd.read_until(b'\n', &mut line)? != 0 {
        bail!("原文件比 Parquet 多行(Parquet {n} 行)");
    }
    let (s, r) = (hex(&hs.finalize()), hex(&hr.finalize()));
    if r != s {
        bail!("{} 逐行相同但整份 sha256 不同(末行换行标记不对)", pq.display());
    }
    Ok(Verify { lines: n, src_sha256: s })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn iso_ms_matches_python() {
        assert_eq!(iso_ms(1795575600018), "2026-11-25T03:00:00.018Z");
        assert_eq!(iso_ms(1795575600000), "2026-11-25T03:00:00Z");
        assert_eq!(iso_ms(1795575600100), "2026-11-25T03:00:00.1Z");
        assert_eq!(iso_ms(0), "1970-01-01T00:00:00Z");
    }

    #[test]
    fn encode_roundtrips_and_falls_back() {
        let lines: [&[u8]; 7] = [
            br#"{"recv_wall_ns":1795575600022472519,"recv_mono_ns":0,"sending_ts_ms":null,"ts_prec":null,"sent_ts_ms":1795575600018,"channel":"orderbook_delta","ticker":"KXBTC15M-26NOV242215-15","msg":{"type":"orderbook_delta","sid":3,"seq":64466476,"msg":{"market_ticker":"KXBTC15M-26NOV242215-15","market_id":"01a20a36-cea7-7318-a399-aeaa72770f55","clock":27031999557,"price_dollars":"0.0010","delta_fp":"20000.00","side":"no","ts":"2026-11-25T03:00:00.018Z","ts_ms":1795575600018},"sending_ts_ms":1795575600018}}"#,
            br#"{"recv_wall_ns":1,"recv_mono_ns":2,"raw_wall_ns":3,"sending_ts_ms":4,"ts_prec":"ms","sent_ts_ms":5,"channel":"trade","ticker":"KXETH","msg":{"type":"trade","sid":9,"seq":7,"msg":{"trade_id":"0a1b2c3d-0000-4fff-8aaa-123456789abc","market_ticker":"KXOTHER","yes_price_dollars":"0.4400","no_price_dollars":"0.5600","count_fp":"3.00","taker_side":"yes","taker_outcome_side":"yes","taker_book_side":"bid","is_block_trade":false,"ts":1795575600,"ts_ms":1795575600123},"sending_ts_ms":6}}"#,
            br#"{"recv_wall_ns":1,"recv_mono_ns":2,"sending_ts_ms":4,"ts_prec":"ms","sent_ts_ms":5,"channel":"ticker","ticker":"X","msg":{"type":"ticker","sid":9,"msg":{"market_id":"a","price": 1.50e0 ,"z":[1,2]},"sending_ts_ms":6}}"#,
            br#"{"recv_wall_ns":1,"recv_mono_ns":2,"sending_ts_ms":4,"ts_prec":null,"sent_ts_ms":5,"channel":"orderbook_delta","ticker":"X","msg":{"type":"orderbook_delta","sid":3,"seq":null,"msg":{"market_ticker":"X","extra":1},"sending_ts_ms":6}}"#,
            br#"{"recv_mono_ns":2, "recv_wall_ns":1}"#,
            b"not json \xff",
            b"",
        ];
        for l in lines {
            let r = encode(l);
            let got = match r.raw {
                Some(x) => x.to_vec(),
                None => {
                    let mut s = String::new();
                    write_line(&mut s, &r);
                    s.into_bytes()
                }
            };
            assert_eq!(got, l, "{}", String::from_utf8_lossy(l));
        }
        assert!(encode(lines[0]).raw.is_none() && encode(lines[0]).mm_json.is_none());
        assert!(encode(lines[1]).trade_id.is_some());
        assert!(encode(lines[2]).mm_json.is_some());
        assert!(encode(lines[3]).mm_json.is_some() && encode(lines[3]).raw.is_none());
        assert!(encode(lines[4]).raw.is_some());
    }

    #[test]
    fn file_roundtrip_with_and_without_final_newline() {
        let d = std::env::temp_dir().join(format!("rawpq-test-{}", std::process::id()));
        std::fs::create_dir_all(&d).unwrap();
        let body = br#"{"recv_wall_ns":1,"recv_mono_ns":2,"sending_ts_ms":4,"ts_prec":"ms","sent_ts_ms":5,"channel":"ticker","ticker":"X","msg":{"type":"ticker","sid":9,"msg":{"a":1},"sending_ts_ms":6}}"#;
        for final_nl in [true, false] {
            let mut text = Vec::new();
            for k in 0..3 {
                text.extend_from_slice(body);
                if k < 2 || final_nl {
                    text.push(b'\n');
                }
            }
            text.extend_from_slice(b"weird line\r\n");
            text.extend_from_slice(body);
            if final_nl {
                text.push(b'\n');
            }
            let gz = d.join("h.jsonl.gz");
            let mut e = flate2::write::GzEncoder::new(std::fs::File::create(&gz).unwrap(), flate2::Compression::fast());
            e.write_all(&text).unwrap();
            e.finish().unwrap();
            let pq = d.join("h.parquet");
            let st = write_parquet(&gz, &pq, 3).unwrap();
            assert_eq!(st.final_newline, final_nl);
            verify(&gz, &pq).unwrap();
            let mut out = Vec::new();
            cat(&pq, &mut out).unwrap();
            assert_eq!(out, text);
        }
        std::fs::remove_dir_all(&d).unwrap();
    }
}
