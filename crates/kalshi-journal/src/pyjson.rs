use kalshi_core::pyfmt::py_float_repr;
use serde_json::Value;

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
}
