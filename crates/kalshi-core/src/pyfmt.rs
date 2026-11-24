pub fn py_round(x: f64) -> i64 {
    let r = x.round();
    if (x - x.trunc()).abs() == 0.5 {
        let t = x.trunc();
        if (t as i64) % 2 == 0 {
            t as i64
        } else {
            r as i64
        }
    } else {
        r as i64
    }
}

pub fn py_round_n(x: f64, n: usize) -> f64 {
    if !x.is_finite() {
        return x;
    }
    format!("{:.*}", n, x).parse().unwrap_or(x)
}

pub fn py_float_repr(x: f64) -> String {
    if x.is_nan() {
        return "nan".into();
    }
    if x.is_infinite() {
        return if x > 0.0 { "inf".into() } else { "-inf".into() };
    }
    let neg = x.is_sign_negative();
    let (digits, exp) = shortest_digits(x.abs());
    let mut out = String::with_capacity(digits.len() + 8);
    if neg {
        out.push('-');
    }
    if !(-5 < exp && exp < 16) {
        out.push_str(&digits[..1]);
        if digits.len() > 1 {
            out.push('.');
            out.push_str(&digits[1..]);
        }
        out.push('e');
        out.push(if exp < 0 { '-' } else { '+' });
        out.push_str(&format!("{:02}", exp.unsigned_abs()));
    } else if exp >= 0 {
        let int_len = exp as usize + 1;
        if digits.len() <= int_len {
            out.push_str(&digits);
            out.extend(std::iter::repeat_n('0', int_len - digits.len()));
            out.push_str(".0");
        } else {
            out.push_str(&digits[..int_len]);
            out.push('.');
            out.push_str(&digits[int_len..]);
        }
    } else {
        out.push_str("0.");
        out.extend(std::iter::repeat_n('0', (-exp - 1) as usize));
        out.push_str(&digits);
    }
    out
}

fn split_exp(s: &str) -> (String, i32) {
    let (mant, exp) = s.split_once('e').unwrap_or((s, "0"));
    let digits: String = mant.chars().filter(|c| *c != '.').collect();
    (digits, exp.parse().unwrap_or(0))
}

fn shortest_digits(x: f64) -> (String, i32) {
    let short = format!("{x:e}");
    let (sd, se) = split_exp(&short);
    let n = sd.len();
    let exact = format!("{:.*e}", n - 1, x);
    if exact.parse::<f64>().ok() != Some(x) {
        return (sd, se);
    }
    let (mut d, e) = split_exp(&exact);
    while d.len() > 1 && d.ends_with('0') {
        d.pop();
    }
    (d, e)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[allow(clippy::excessive_precision)]
    fn float_repr_ties_round_half_even() {
        assert_eq!(py_float_repr(1828523348.36328125), "1828523348.3632812");
        assert_eq!(py_float_repr(0.71619415283203125), "0.7161941528320312");
        assert_eq!(py_float_repr(195675553085686.125), "195675553085686.12");
        for k in [1u64, 3, 5, 77, 129, 255] {
            let x = 1_800_000_000.0 + k as f64 / 256.0;
            assert_eq!(py_float_repr(x).parse::<f64>().unwrap(), x);
        }
        for k in [1u64, 3, 12345, 131071] {
            let x = k as f64 / 131072.0;
            assert_eq!(py_float_repr(x).parse::<f64>().unwrap(), x);
        }
        assert_eq!(
            py_float_repr(1_800_000_000.0 + 3.0 / 256.0),
            "1800000000.0117188"
        );
        assert_eq!(py_float_repr(93_877.0 / 131_072.0), "0.7162246704101562");
    }

    #[test]
    fn float_repr_matches_python() {
        let cases: &[(f64, &str)] = &[
            (0.0, "0.0"),
            (-0.0, "-0.0"),
            (1.0, "1.0"),
            (5.0, "5.0"),
            (0.1, "0.1"),
            (0.55, "0.55"),
            (1.0 / 3.0, "0.3333333333333333"),
            (0.1 + 0.2, "0.30000000000000004"),
            (0.0001, "0.0001"),
            (0.00001, "1e-05"),
            (0.000012345, "1.2345e-05"),
            (123456.789, "123456.789"),
            (1e15, "1000000000000000.0"),
            (1e16, "1e+16"),
            (1.5e16, "1.5e+16"),
            (9999999999999998.0, "9999999999999998.0"),
            (1e300, "1e+300"),
            (-2.5e-7, "-2.5e-07"),
            (1_800_000_000.25, "1800000000.25"),
            (5e-324, "5e-324"),
            (f64::MAX, "1.7976931348623157e+308"),
            (f64::NAN, "nan"),
            (f64::INFINITY, "inf"),
            (f64::NEG_INFINITY, "-inf"),
        ];
        for (x, want) in cases {
            assert_eq!(py_float_repr(*x), *want, "x={x:e}");
        }
    }
    #[test]
    fn rounding_matches_python() {
        assert_eq!(py_round(2.5), 2);
        assert_eq!(py_round(3.5), 4);
        assert_eq!(py_round(-2.5), -2);
        assert_eq!(py_round(249.6), 250);
        assert_eq!(py_round_n(1.0005, 3), 1.0);
        assert_eq!(py_round_n(60029.5, 4), 60029.5);
        assert_eq!(py_round_n(0.125, 2), 0.12);
    }
}
