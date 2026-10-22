pub const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY,v TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS orders(intent TEXT PRIMARY KEY, market TEXT NOT NULL, token TEXT NOT NULL,
  created REAL NOT NULL, day TEXT NOT NULL, status TEXT NOT NULL, order_id TEXT UNIQUE,
  quantity TEXT NOT NULL, price TEXT NOT NULL, cap TEXT NOT NULL, matched TEXT NOT NULL DEFAULT '0',
  charge TEXT NOT NULL, decision TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS events(seq INTEGER PRIMARY KEY, at REAL NOT NULL, intent TEXT, kind TEXT NOT NULL, data TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS trades(id TEXT NOT NULL,order_id TEXT NOT NULL,payload TEXT NOT NULL,PRIMARY KEY(id,order_id));
CREATE TABLE IF NOT EXISTS execution_tape(
  intent TEXT NOT NULL,stage TEXT NOT NULL,at REAL NOT NULL,levels TEXT,details TEXT NOT NULL,
  PRIMARY KEY(intent,stage));";

#[cfg(test)]
mod tests {
    #[test]
    fn schema_has_tables() {
        for t in ["meta(", "orders(", "events(", "trades(", "execution_tape("] {
            assert!(super::SCHEMA.contains(t));
        }
    }
}
