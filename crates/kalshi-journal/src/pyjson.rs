use kalshi_core::pyfmt::py_float_repr;
use serde_json::{Map, Number, Value};

pub fn py_json_loads(s: &str) -> Result<Value, String> {
    let mut p = Parser {
        b: s.as_bytes(),
        s,
        i: 0,
    };
    p.ws();
    let v = p.value(0)?;
    p.ws();
    if p.i != p.b.len() {
        return Err(format!("第 {} 字节后有多余字符", p.i));
    }
    Ok(v)
}

struct Parser<'a> {
    b: &'a [u8],
    s: &'a str,
    i: usize,
}

const MAX_DEPTH: usize = 64;

impl Parser<'_> {
    fn ws(&mut self) {
        while self.i < self.b.len() && matches!(self.b[self.i], b' ' | b'\t' | b'\n' | b'\r') {
            self.i += 1;
        }
    }

    fn err<T>(&self, m: &str) -> Result<T, String> {
        Err(format!("JSON 解析失败(第 {} 字节): {m}", self.i))
    }

    fn eat(&mut self, lit: &str) -> bool {
        if self.b[self.i..].starts_with(lit.as_bytes()) {
            self.i += lit.len();
            true
        } else {
            false
        }
    }

    fn value(&mut self, depth: usize) -> Result<Value, String> {
        match self.b.get(self.i) {
            None => self.err("意外结束"),
            Some(b'{' | b'[') if depth >= MAX_DEPTH => self.err("嵌套超过 64 层"),
            Some(b'{') => self.object(depth),
            Some(b'[') => self.array(depth),
            Some(b'"') => Ok(Value::String(self.string()?)),
            Some(b't') if self.eat("true") => Ok(Value::Bool(true)),
            Some(b'f') if self.eat("false") => Ok(Value::Bool(false)),
            Some(b'n') if self.eat("null") => Ok(Value::Null),
            Some(b'-' | b'0'..=b'9') => self.number(),
            _ => self.err("不认识的值(NaN / Infinity 不支持)"),
        }
    }

    fn object(&mut self, depth: usize) -> Result<Value, String> {
        self.i += 1;
        let mut m = Map::new();
        self.ws();
        if self.eat("}") {
            return Ok(Value::Object(m));
        }
        loop {
            self.ws();
            if self.b.get(self.i) != Some(&b'"') {
                return self.err("键必须是字符串");
            }
            let k = self.string()?;
            self.ws();
            if !self.eat(":") {
                return self.err("缺 ':'");
            }
            self.ws();
            let v = self.value(depth + 1)?;
            m.insert(k, v);
            self.ws();
            if self.eat(",") {
                continue;
            }
            if self.eat("}") {
                return Ok(Value::Object(m));
            }
            return self.err("缺 ',' 或 '}'");
        }
    }

    fn array(&mut self, depth: usize) -> Result<Value, String> {
        self.i += 1;
        let mut a = Vec::new();
        self.ws();
        if self.eat("]") {
            return Ok(Value::Array(a));
        }
        loop {
            self.ws();
            a.push(self.value(depth + 1)?);
            self.ws();
            if self.eat(",") {
                continue;
            }
            if self.eat("]") {
                return Ok(Value::Array(a));
            }
            return self.err("缺 ',' 或 ']'");
        }
    }

    fn hex4(&mut self) -> Result<u32, String> {
        let h = self.s.get(self.i..self.i + 4).ok_or("\\u 后不足 4 位")?;
        let v = u32::from_str_radix(h, 16).map_err(|_| format!("坏的 \\u{h}"))?;
        if !h.bytes().all(|c| c.is_ascii_hexdigit()) {
            return self.err("坏的 \\u");
        }
        self.i += 4;
        Ok(v)
    }

    fn string(&mut self) -> Result<String, String> {
        self.i += 1;
        let mut out = String::new();
        loop {
            let start = self.i;
            while self.i < self.b.len()
                && !matches!(self.b[self.i], b'"' | b'\\')
                && self.b[self.i] >= 0x20
            {
                self.i += 1;
            }
            out.push_str(&self.s[start..self.i]);
            match self.b.get(self.i) {
                None => return self.err("字符串没有结束"),
                Some(b'"') => {
                    self.i += 1;
                    return Ok(out);
                }
                Some(b'\\') => {
                    self.i += 1;
                    let c = *self.b.get(self.i).ok_or("转义后意外结束")?;
                    self.i += 1;
                    match c {
                        b'"' => out.push('"'),
                        b'\\' => out.push('\\'),
                        b'/' => out.push('/'),
                        b'b' => out.push('\u{8}'),
                        b'f' => out.push('\u{c}'),
                        b'n' => out.push('\n'),
                        b'r' => out.push('\r'),
                        b't' => out.push('\t'),
                        b'u' => {
                            let hi = self.hex4()?;
                            let cp = if (0xD800..0xDC00).contains(&hi) {
                                if !self.eat("\\u") {
                                    return self.err("单独的高代理项");
                                }
                                let lo = self.hex4()?;
                                if !(0xDC00..0xE000).contains(&lo) {
                                    return self.err("代理项不成对");
                                }
                                0x10000 + ((hi - 0xD800) << 10) + (lo - 0xDC00)
                            } else if (0xDC00..0xE000).contains(&hi) {
                                return self.err("单独的低代理项");
                            } else {
                                hi
                            };
                            out.push(char::from_u32(cp).ok_or("坏码点")?);
                        }
                        _ => return self.err("不认识的转义"),
                    }
                }
                Some(_) => return self.err("字符串里有未转义的控制字符"),
            }
        }
    }

    fn number(&mut self) -> Result<Value, String> {
        let start = self.i;
        if self.b[self.i] == b'-' {
            self.i += 1;
        }
        let digits = |p: &mut Self| {
            let s = p.i;
            while p.i < p.b.len() && p.b[p.i].is_ascii_digit() {
                p.i += 1;
            }
            p.i - s
        };
        match self.b.get(self.i) {
            Some(b'0') => self.i += 1,
            Some(b'1'..=b'9') => {
                digits(self);
            }
            _ => return self.err("坏数字"),
        }
        let mut float = false;
        if self.b.get(self.i) == Some(&b'.') {
            self.i += 1;
            if digits(self) == 0 {
                return self.err("小数点后没有数字");
            }
            float = true;
        }
        if matches!(self.b.get(self.i), Some(b'e' | b'E')) {
            self.i += 1;
            if matches!(self.b.get(self.i), Some(b'+' | b'-')) {
                self.i += 1;
            }
            if digits(self) == 0 {
                return self.err("指数没有数字");
            }
            float = true;
        }
        let text = &self.s[start..self.i];
        if float {
            let x: f64 = text.parse().map_err(|_| format!("坏浮点 {text}"))?;
            return Number::from_f64(x)
                .map(Value::Number)
                .ok_or_else(|| format!("浮点溢出 {text}"));
        }
        if let Ok(v) = text.parse::<i64>() {
            return Ok(Value::Number(v.into()));
        }
        if let Ok(v) = text.parse::<u64>() {
            return Ok(Value::Number(v.into()));
        }
        Err(format!("整数超出 64 位 {text}"))
    }
}

pub fn py_json_dumps(v: &Value) -> String {
    let mut out = String::new();
    write_value(&mut out, v);
    out
}

fn write_value(out: &mut String, v: &Value) {
    match v {
        Value::Null => out.push_str("null"),
        Value::Bool(true) => out.push_str("true"),
        Value::Bool(false) => out.push_str("false"),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                out.push_str(&i.to_string());
            } else if let Some(u) = n.as_u64() {
                out.push_str(&u.to_string());
            } else {
                out.push_str(&py_float_repr(n.as_f64().unwrap_or(0.0)));
            }
        }
        Value::String(s) => write_str(out, s),
        Value::Array(a) => {
            out.push('[');
            for (i, x) in a.iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                write_value(out, x);
            }
            out.push(']');
        }
        Value::Object(m) => {
            out.push('{');
            for (i, (k, x)) in m.iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                write_str(out, k);
                out.push_str(": ");
                write_value(out, x);
            }
            out.push('}');
        }
    }
}

fn write_str(out: &mut String, s: &str) {
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            ' '..='~' => out.push(c),
            _ => {
                let mut buf = [0u16; 2];
                for unit in c.encode_utf16(&mut buf) {
                    out.push_str(&format!("\\u{:04x}", unit));
                }
            }
        }
    }
    out.push('"');
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn matches_python_json_dumps() {
        let v = json!({"b": 1, "a": [1.0, 0.5, null, true, false], "c": "x\"y\\z\n\t\u{1}\u{7f}é中😀", "d": {}, "e": []});
        assert_eq!(
            py_json_dumps(&v),
            r#"{"b": 1, "a": [1.0, 0.5, null, true, false], "c": "x\"y\\z\n\t\u0001\u007f\u00e9\u4e2d\ud83d\ude00", "d": {}, "e": []}"#
        );
        assert_eq!(py_json_dumps(&json!(1e-5)), "1e-05");
        assert_eq!(py_json_dumps(&json!(1e16)), "1e+16");
        assert_eq!(py_json_dumps(&json!(-0.0)), "-0.0");
        assert_eq!(py_json_dumps(&json!("/")), "\"/\"");
        assert_eq!(py_json_dumps(&json!(u64::MAX)), "18446744073709551615");
    }

    #[test]
    fn loads_round_trips_17_digit_floats() {
        let s = r#"{"ts": 1702101230.3037345, "q": 0.9862504999999999, "n": 5, "neg": -0, "e": 1E5, "x": [1.5e-07, -0.0]}"#;
        let v = py_json_loads(s).unwrap();
        assert_eq!(v["ts"].as_f64(), Some(1702101230.3037345));
        assert!(v["n"].is_i64());
        assert_eq!(
            py_json_dumps(&v),
            r#"{"ts": 1702101230.3037345, "q": 0.9862504999999999, "n": 5, "neg": 0, "e": 100000.0, "x": [1.5e-07, -0.0]}"#
        );
    }

    #[test]
    fn loads_depth_limit_64() {
        let ok = format!("{}{}", "[".repeat(64), "]".repeat(64));
        assert!(py_json_loads(&ok).is_ok());
        let deep = format!("{}{}", "[".repeat(65), "]".repeat(65));
        assert!(py_json_loads(&deep).is_err());
        let deep_obj = format!("{}1{}", "{\"a\": ".repeat(65), "}".repeat(65));
        assert!(py_json_loads(&deep_obj).is_err());
        let huge = "[".repeat(1_000_000);
        assert!(py_json_loads(&huge).is_err());
    }

    #[test]
    fn loads_strings_escapes_and_dup_keys() {
        let v = py_json_loads(
            "  {\"a\": \"x\\\"\\\\\\/\\b\\f\\n\\r\\t\\u00e9\\ud83d\\ude00中\", \"b\": 1, \"a\": 2}\n",
        )
        .unwrap();
        assert_eq!(py_json_dumps(&v), r#"{"a": 2, "b": 1}"#);
        let v = py_json_loads(r#""x\"\\\/\b\f\n\r\t\u00e9\ud83d\ude00""#).unwrap();
        assert_eq!(v.as_str(), Some("x\"\\/\u{8}\u{c}\n\r\t\u{e9}\u{1F600}"));
        for bad in [
            "NaN",
            "Infinity",
            "-Infinity",
            "1e400",
            "[1,]",
            "{\"a\" 1}",
            "\"\\ud800\"",
            "01",
            "1.",
            "18446744073709551616",
            "[1] x",
            "\"a\nb\"",
        ] {
            assert!(py_json_loads(bad).is_err(), "{bad}");
        }
        assert_eq!(py_json_loads("[]").unwrap(), json!([]));
        assert_eq!(
            py_json_loads("-9223372036854775808").unwrap(),
            json!(i64::MIN)
        );
        assert_eq!(
            py_json_loads("18446744073709551615").unwrap(),
            json!(u64::MAX)
        );
    }

    #[test]
    fn dumps_loads_dumps_is_identity_on_random_floats() {
        let mut s: u64 = 0x9E37_79B9_7F4A_7C15;
        for _ in 0..200_000 {
            s ^= s << 13;
            s ^= s >> 7;
            s ^= s << 17;
            let x = f64::from_bits(s);
            if !x.is_finite() {
                continue;
            }
            let v = json!({"x": x, "a": [x, 1]});
            let t = py_json_dumps(&v);
            let back = py_json_loads(&t).unwrap();
            assert_eq!(back["x"].as_f64().unwrap().to_bits(), x.to_bits(), "{t}");
            assert_eq!(py_json_dumps(&back), t);
        }
    }
}
