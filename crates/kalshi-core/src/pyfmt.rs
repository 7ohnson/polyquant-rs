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

#[cfg(test)]
mod tests {
    use super::*;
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
